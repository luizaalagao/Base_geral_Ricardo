from pathlib import Path
import sqlite3
import unicodedata
import urllib.request
import json
import csv
import hashlib
import re
import pandas as pd

# ============================================================
# PROJETO TRANSFERENCIAS - COLETA NACIONAL 2015-2024
# Processa CSVs do Cidacs e gera duas bases Parquet.
#
# IMPORTANTE:
# - Auxilio Brasil: valor das parcelas registradas, nao saque.
# - Auxilio Emergencial: valor disponibilizado, nao saque.
# - O arquivo do Auxilio Emergencial recebido nao contem
#   "observacao"; nao e possivel identificar devolucoes/retenções.
# - NIS nao e contado como familia e nao e exportado.
# - Codigo SIAFI do Auxilio Brasil convertido diretamente para IBGE
#   pela tabela oficial de correspondencia do Tesouro Nacional (tabmun.csv).
# - Sem correspondencia por nome/alias: o codigo SIAFI e a chave do de-para.
# ============================================================

ROOT = Path(__file__).resolve().parents[1]

BRUTOS = ROOT / "dados" / "brutos"
PROCESSADOS = ROOT / "dados" / "processados"
INTERMEDIARIOS = PROCESSADOS / "intermediarios"
FINAIS = PROCESSADOS / "finais"
LOGS = ROOT / "logs"

for pasta in [INTERMEDIARIOS, FINAIS, LOGS]:
    pasta.mkdir(parents=True, exist_ok=True)

def localizar_csv(pasta, termos):
    """Localiza CSV sem depender de acentos ou grafia exata do arquivo."""
    pasta = Path(pasta)
    if not pasta.exists():
        raise FileNotFoundError(f"Pasta nao encontrada: {pasta}")

    candidatos = [
        arquivo for arquivo in pasta.iterdir()
        if arquivo.is_file() and arquivo.suffix.lower() in {".csv", ".txt"}
    ]

    def normalizar_arquivo(texto):
        texto = unicodedata.normalize("NFKD", str(texto))
        texto = "".join(c for c in texto if not unicodedata.combining(c))
        return re.sub(r"[^A-Z0-9]", "", texto.upper())

    termos_norm = [normalizar_arquivo(t) for t in termos]

    for arquivo in candidatos:
        nome_norm = normalizar_arquivo(arquivo.stem)
        if all(termo in nome_norm for termo in termos_norm):
            return arquivo

    encontrados = [a.name for a in candidatos]
    raise FileNotFoundError(
        f"Nao encontrei arquivo com os termos {termos} em {pasta}. "
        f"Arquivos encontrados: {encontrados}"
    )


ARQ_PBF = localizar_csv(
    BRUTOS / "pbf_agregado",
    ["bolsa familia", "familias beneficiarias"]
)
ARQ_AB = localizar_csv(
    BRUTOS / "auxilio_brasil",
    ["pagamentos", "auxilio", "brasil"]
)
ARQ_AE = localizar_csv(
    BRUTOS / "auxilio_emergencial",
    ["pagamentos", "auxilio", "emergencial"]
)

CHUNK_SIZE = 250_000
DB_PATH = INTERMEDIARIOS / "agregacao_temporaria.sqlite"
MAPEAMENTO_VERSION = "tesouro-tabmun-siafi-ibge-v1"
AUXEM_VERSION = "auxem-aggregation-v1"

# ============================================================
# FUNCOES AUXILIARES
# ============================================================

def normalizar_nome(valor):
    if pd.isna(valor):
        return ""
    texto = str(valor).strip().upper()
    texto = unicodedata.normalize("NFKD", texto)
    texto = "".join(c for c in texto if not unicodedata.combining(c))
    texto = re.sub(r"[^A-Z0-9 ]", " ", texto)
    return re.sub(r"\s+", " ", texto).strip()


def converter_valor(serie):
    """Converte valores no padrao brasileiro, por exemplo 1.234,56."""
    s = serie.astype("string").str.strip()
    s = s.str.replace("R$", "", regex=False).str.replace(" ", "", regex=False)

    tem_virgula = s.str.contains(",", na=False)
    s.loc[tem_virgula] = (
        s.loc[tem_virgula]
        .str.replace(".", "", regex=False)
        .str.replace(",", ".", regex=False)
    )
    return pd.to_numeric(s, errors="coerce")


def converter_aaaamm(serie):
    s = serie.astype("string").str.strip()
    s = s.str.replace(r"\.0$", "", regex=True)
    return pd.to_datetime(s, format="%Y%m", errors="coerce")


def exigir_arquivos():
    arquivos = [ARQ_PBF, ARQ_AB, ARQ_AE]
    ausentes = [str(a) for a in arquivos if not a.exists()]
    if ausentes:
        raise FileNotFoundError(
            "Arquivos nao encontrados. Confira os nomes e caminhos:\n"
            + "\n".join(ausentes)
        )


def criar_conexao():
    con = sqlite3.connect(DB_PATH)
    con.execute("""
        CREATE TABLE IF NOT EXISTS auxbr (
            codigo_ibge TEXT NOT NULL,
            uf TEXT NOT NULL,
            municipio TEXT NOT NULL,
            competencia TEXT NOT NULL,
            mes_referencia TEXT NOT NULL,
            valor REAL,
            registros INTEGER NOT NULL,
            PRIMARY KEY (
                codigo_ibge, competencia, mes_referencia
            )
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS auxem (
            codigo_ibge TEXT NOT NULL,
            uf TEXT NOT NULL,
            municipio TEXT NOT NULL,
            competencia TEXT NOT NULL,
            valor REAL,
            registros INTEGER NOT NULL,
            PRIMARY KEY (codigo_ibge, competencia)
        )
    """)
    con.execute("""
        CREATE TABLE IF NOT EXISTS checkpoints (
            fonte TEXT PRIMARY KEY,
            assinatura TEXT NOT NULL,
            ultimo_bloco INTEGER NOT NULL
        )
    """)
    con.commit()
    return con


# ============================================================
# CHECKPOINTS: RETOMADA SEGURA APOS INTERRUPCAO
# ============================================================

def assinatura_arquivo(caminho, versao):
    stat = caminho.stat()
    return (
        f"{caminho.resolve()}|{stat.st_size}|{stat.st_mtime_ns}|"
        f"{CHUNK_SIZE}|{versao}"
    )


def preparar_checkpoint(con, fonte, tabela, caminho, versao):
    assinatura = assinatura_arquivo(caminho, versao)
    registro = con.execute(
        "SELECT assinatura, ultimo_bloco FROM checkpoints WHERE fonte = ?",
        (fonte,)
    ).fetchone()

    if registro is None or registro[0] != assinatura:
        print(f"   Checkpoint novo/invalido para {fonte}; iniciando do bloco 1.")
        con.execute(f"DELETE FROM {tabela}")
        con.execute(
            """
            INSERT INTO checkpoints (fonte, assinatura, ultimo_bloco)
            VALUES (?, ?, 0)
            ON CONFLICT(fonte) DO UPDATE SET
                assinatura = excluded.assinatura,
                ultimo_bloco = 0
            """,
            (fonte, assinatura)
        )
        con.commit()
        return 0

    ultimo = int(registro[1])
    print(f"   Retomando {fonte} depois do bloco {ultimo:,}.")
    return ultimo


def confirmar_checkpoint(con, fonte, numero_bloco):
    con.execute(
        "UPDATE checkpoints SET ultimo_bloco = ? WHERE fonte = ?",
        (numero_bloco, fonte)
    )


# ============================================================
# DE-PARA OFICIAL: CODIGO SIAFI -> CODIGO IBGE
# Fonte: Tesouro Transparente / STN - tabmun.csv
# ============================================================

URL_TABMUN = (
    "https://www.tesourotransparente.gov.br/ckan/dataset/"
    "abb968cb-3710-4f85-89cf-875c91b9c7f6/resource/"
    "eebb3bc6-9eea-4496-8bcf-304f33155282/download/tabmun.csv"
)
PASTA_DOCUMENTACAO = ROOT / "documentacao"
PASTA_DOCUMENTACAO.mkdir(parents=True, exist_ok=True)
ARQ_TABMUN = PASTA_DOCUMENTACAO / "tabmun_siafi_ibge.csv"


def padronizar_codigo_siafi(serie):
    return (
        serie.astype("string")
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
        .str.zfill(4)
    )


def padronizar_codigo_ibge(serie):
    return (
        serie.astype("string")
        .str.strip()
        .str.replace(r"\.0$", "", regex=True)
        .str.zfill(7)
    )


def obter_mapa_siafi_ibge():
    """Baixa/lê o de-para oficial SIAFI-IBGE do Tesouro Nacional."""
    global MAPEAMENTO_VERSION
    if not ARQ_TABMUN.exists():
        print("   Baixando tabmun.csv do Tesouro Transparente...")
        temporario = ARQ_TABMUN.with_suffix(".csv.part")
        req = urllib.request.Request(
            URL_TABMUN,
            headers={"User-Agent": "Mozilla/5.0 projeto-transferencias/1.0"}
        )
        try:
            with urllib.request.urlopen(req, timeout=120) as resposta:
                conteudo = resposta.read()
            if not conteudo:
                raise RuntimeError("O arquivo tabmun.csv veio vazio.")
            temporario.write_bytes(conteudo)
            temporario.replace(ARQ_TABMUN)
        except Exception as erro:
            if temporario.exists():
                temporario.unlink()
            raise RuntimeError(
                "Nao foi possivel baixar a tabela SIAFI-IBGE automaticamente. "
                "Baixe o recurso CSV na pagina "
                "https://www.tesourotransparente.gov.br/ckan/dataset/"
                "lista-de-municipios-do-siafi e salve como "
                f"{ARQ_TABMUN}. Erro original: {erro}"
            )

    # A tabela do Tesouro e publicada sem garantia de nomes de colunas; o
    # layout documentado possui cinco campos: SIAFI, id/CNPJ, municipio, UF, IBGE.
    codificacoes = ["utf-8-sig", "latin1"]
    df = None
    ultimo_erro = None

    for encoding in codificacoes:
        try:
            with open(ARQ_TABMUN, "r", encoding=encoding, newline="") as arquivo:
                amostra = arquivo.read(65536)

            try:
                delimitador = csv.Sniffer().sniff(
                    amostra[:20000], delimiters=",;\t|"
                ).delimiter
            except csv.Error:
                delimitador = ";"

            df = pd.read_csv(
                ARQ_TABMUN,
                sep=delimitador,
                header=None,
                names=[
                    "codigo_municipio_siafi",
                    "id",
                    "nome_municipio",
                    "uf",
                    "codigo_ibge"
                ],
                dtype="string",
                encoding=encoding,
                engine="python",
                on_bad_lines="error"
            )
            break
        except Exception as erro:
            ultimo_erro = erro
            df = None

    if df is None:
        raise RuntimeError(f"Falha ao ler tabmun.csv: {ultimo_erro}")

    # Remove cabeçalho, caso a versão do arquivo contenha um.
    primeira = normalizar_nome(df.iloc[0]["codigo_municipio_siafi"])
    if "CODIGO" in primeira and "SIAFI" in primeira:
        df = df.iloc[1:].copy()

    df["codigo_municipio_siafi"] = padronizar_codigo_siafi(
        df["codigo_municipio_siafi"]
    )
    df["codigo_ibge"] = padronizar_codigo_ibge(df["codigo_ibge"])
    df["uf"] = df["uf"].astype("string").str.upper().str.strip()
    df["nome_municipio"] = df["nome_municipio"].astype("string").str.strip()

    df = df.dropna(subset=[
        "codigo_municipio_siafi", "codigo_ibge", "uf", "nome_municipio"
    ])
    df = df[
        df["codigo_municipio_siafi"].str.fullmatch(r"\d{4}", na=False)
        & df["codigo_ibge"].str.fullmatch(r"\d{7}", na=False)
    ].copy()

    conflitos = (
        df.groupby("codigo_municipio_siafi")["codigo_ibge"]
        .nunique()
    )
    conflitos = conflitos[conflitos > 1]
    if not conflitos.empty:
        df[df["codigo_municipio_siafi"].isin(conflitos.index)].to_csv(
            LOGS / "conflitos_tabela_siafi_ibge.csv",
            index=False,
            encoding="utf-8-sig"
        )
        raise ValueError(
            "A tabela oficial possui codigos SIAFI associados a mais de um "
            "codigo IBGE. Consulte logs/conflitos_tabela_siafi_ibge.csv."
        )

    df = df.drop_duplicates("codigo_municipio_siafi")
    mapa = df.set_index("codigo_municipio_siafi")[[
        "codigo_ibge", "nome_municipio", "uf"
    ]].to_dict("index")

    if len(mapa) < 5000:
        raise RuntimeError(
            f"A tabela SIAFI-IBGE retornou apenas {len(mapa):,} codigos. "
            "Verifique o delimitador e o layout de tabmun.csv."
        )

    # O hash do de-para entra na assinatura do checkpoint. Se a tabela oficial
    # mudar, somente a agregacao do Auxilio Brasil sera refeita.
    hash_mapa = hashlib.sha256(ARQ_TABMUN.read_bytes()).hexdigest()[:16]
    MAPEAMENTO_VERSION = f"tesouro-tabmun-siafi-ibge-v1:{hash_mapa}"

    print(f"   {len(mapa):,} codigos SIAFI associados ao IBGE carregados.")
    print(f"   Versao do de-para: {hash_mapa}")
    print(f"   Arquivo de referencia: {ARQ_TABMUN}")
    return mapa


def mapear_municipios_auxbr(df, mapa_siafi):
    """Faz o de-para pelo codigo SIAFI, nao por nome do municipio."""
    df = df.copy()
    df["codigo_municipio_siafi"] = padronizar_codigo_siafi(
        df["codigo_municipio_siafi"]
    )

    mapeados = df["codigo_municipio_siafi"].map(mapa_siafi)
    df["codigo_ibge"] = mapeados.map(
        lambda x: x.get("codigo_ibge") if isinstance(x, dict) else None
    )
    df["municipio_ibge"] = mapeados.map(
        lambda x: x.get("nome_municipio") if isinstance(x, dict) else None
    )
    df["uf_ibge"] = mapeados.map(
        lambda x: x.get("uf") if isinstance(x, dict) else None
    )

    sem = df["codigo_ibge"].isna()
    if sem.any():
        log_path = LOGS / "codigos_siafi_nao_correspondidos.csv"
        faltantes = (
            df.loc[sem, [
                "codigo_municipio_siafi", "uf", "nome_municipio"
            ]]
            .value_counts(dropna=False)
            .reset_index(name="registros")
        )
        if log_path.exists():
            anterior = pd.read_csv(log_path, dtype="string")
            faltantes = pd.concat([anterior, faltantes], ignore_index=True)
            faltantes = faltantes.groupby(
                ["codigo_municipio_siafi", "uf", "nome_municipio"],
                dropna=False,
                as_index=False
            )["registros"].sum()
        faltantes.to_csv(log_path, index=False, encoding="utf-8-sig")

    return df


# ============================================================
# 1. BOLSA FAMILIA - JA AGREGADO
# ============================================================

def processar_pbf():
    print("\n[1/3] Processando Bolsa Familia...")

    colunas = [
        "codigo_ibge",
        "anomes_s",
        "qtd_familias_beneficiarias_bolsa_familia_s",
        "valor_repassado_bolsa_familia_s",
        "pbf_vlr_medio_benef_f",
        "SIGLAUF",
        "MUNICIPIO"
    ]

    df = pd.read_csv(
        ARQ_PBF,
        usecols=colunas,
        dtype="string",
        encoding="utf-8-sig"
    )

    df["competencia"] = converter_aaaamm(df["anomes_s"])
    df = df[df["competencia"].between("2015-01-01", "2024-12-01")].copy()

    df["codigo_ibge"] = (
        df["codigo_ibge"].astype("string").str.replace(r"\.0$", "", regex=True).str.zfill(7)
    )
    df["uf"] = df["SIGLAUF"].str.upper().str.strip()
    df["municipio"] = df["MUNICIPIO"].str.strip()

    df["familias_beneficiarias"] = converter_valor(
        df["qtd_familias_beneficiarias_bolsa_familia_s"]
    )
    df["valor_total_repassado"] = converter_valor(
        df["valor_repassado_bolsa_familia_s"]
    )
    df["valor_medio_beneficio"] = converter_valor(
        df["pbf_vlr_medio_benef_f"]
    )

    df["programa"] = "BOLSA_FAMILIA"
    df["fase_programa"] = df["competencia"].apply(
        lambda d: "PBF_ANTERIOR" if d < pd.Timestamp("2021-11-01")
        else ("NOVO_PBF" if d >= pd.Timestamp("2023-03-01") else "LACUNA_PBF")
    )

    # O dataset agregado nao cobre nov/2021 a fev/2023.
    df = df[df["fase_programa"] != "LACUNA_PBF"].copy()

    resultado = df[[
        "codigo_ibge", "uf", "municipio", "competencia",
        "programa", "fase_programa", "familias_beneficiarias",
        "valor_total_repassado", "valor_medio_beneficio"
    ]].copy()

    resultado["valor_parcelas_registradas"] = pd.NA
    resultado["valor_disponibilizado"] = pd.NA
    resultado["qtd_registros_parcela"] = pd.NA
    resultado["mes_referencia_folha_min"] = pd.NA
    resultado["mes_referencia_folha_max"] = pd.NA
    resultado["qtd_referencias_folha"] = pd.NA
    resultado["referencia_temporal"] = "competencia_referencia_dataset"

    if resultado.duplicated(["codigo_ibge", "competencia", "programa"]).any():
        raise ValueError("Duplicidades encontradas no PBF agregado.")

    destino = INTERMEDIARIOS / "pbf_municipal.parquet"
    resultado.to_parquet(destino, index=False, compression="zstd")
    print(f"   PBF: {len(resultado):,} linhas gravadas.")
    return resultado


# ============================================================
# 2. AUXILIO BRASIL - LEITURA EM BLOCOS + SQLITE
# ============================================================

def processar_auxilio_brasil(con, mapa_siafi):
    print("\n[2/3] Processando Auxilio Brasil em blocos...")

    colunas = [
        "codigo_municipio_siafi",
        "mes_competencia",
        "mes_referencia",
        "nome_municipio",
        "uf",
        "valor_parcela"
    ]

    total_linhas = 0
    total_sem_codigo = 0
    ultimo_bloco = preparar_checkpoint(
        con, "auxilio_brasil", "auxbr", ARQ_AB, MAPEAMENTO_VERSION
    )

    leitor = pd.read_csv(
        ARQ_AB,
        usecols=colunas,
        dtype="string",
        encoding="utf-8-sig",
        chunksize=CHUNK_SIZE,
        low_memory=True
    )

    for numero, bloco in enumerate(leitor, start=1):
        total_linhas += len(bloco)

        if numero <= ultimo_bloco:
            if numero % 100 == 0:
                print(f"   Retomada: pulando bloco ja confirmado {numero:,}.")
            continue

        bloco["competencia"] = converter_aaaamm(bloco["mes_competencia"])
        bloco["mes_referencia"] = (
            bloco["mes_referencia"].astype("string").str.strip()
        )
        bloco["valor"] = converter_valor(bloco["valor_parcela"])

        bloco = bloco[
            bloco["competencia"].between("2015-01-01", "2024-12-01")
        ].copy()

        bloco = mapear_municipios_auxbr(bloco, mapa_siafi)

        sem_codigo = bloco["codigo_ibge"].isna()
        total_sem_codigo += int(sem_codigo.sum())

        # Interrompe ANTES de gravar este bloco. Assim, ao corrigir o alias,
        # a retomada reprocessa apenas este bloco, sem duplicar os anteriores.
        if sem_codigo.any():
            raise ValueError(
                f"Bloco {numero}: {int(sem_codigo.sum()):,} registros sem "
                "correspondencia na tabela oficial SIAFI-IBGE. Consulte "
                "logs/codigos_siafi_nao_correspondidos.csv. O bloco atual "
                "nao foi gravado; os blocos anteriores continuam salvos "
                "no checkpoint."
            )

        bloco = bloco.dropna(subset=["codigo_ibge", "competencia"])

        # A UF e o nome oficial passam a vir do proprio de-para do Tesouro.
        bloco["uf"] = bloco["uf_ibge"].str.upper().str.strip()
        bloco["municipio"] = bloco["municipio_ibge"]

        agrupado = (
            bloco.groupby(
                [
                    "codigo_ibge", "uf", "municipio",
                    "competencia", "mes_referencia"
                ],
                dropna=False
            )
            .agg(
                valor=("valor", lambda x: x.sum(min_count=1)),
                registros=("valor", "size")
            )
            .reset_index()
        )

        registros = [
            (
                r.codigo_ibge, r.uf, r.municipio,
                r.competencia.strftime("%Y-%m-%d"),
                str(r.mes_referencia),
                None if pd.isna(r.valor) else float(r.valor),
                int(r.registros)
            )
            for r in agrupado.itertuples(index=False)
        ]

        con.executemany("""
            INSERT INTO auxbr (
                codigo_ibge, uf, municipio, competencia,
                mes_referencia, valor, registros
            )
            VALUES (?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(codigo_ibge, competencia, mes_referencia)
            DO UPDATE SET
                valor = CASE
                    WHEN auxbr.valor IS NULL THEN excluded.valor
                    WHEN excluded.valor IS NULL THEN auxbr.valor
                    ELSE auxbr.valor + excluded.valor
                END,
                registros = auxbr.registros + excluded.registros
        """, registros)
        confirmar_checkpoint(con, "auxilio_brasil", numero)
        con.commit()

        print(
            f"   Bloco {numero}: {total_linhas:,} linhas lidas; "
            f"{len(agrupado):,} grupos agregados."
        )

    consulta = pd.read_sql_query("""
        SELECT
            codigo_ibge,
            uf,
            municipio,
            competencia,
            SUM(valor) AS valor_parcelas_registradas,
            SUM(registros) AS qtd_registros_parcela,
            MIN(mes_referencia) AS mes_referencia_folha_min,
            MAX(mes_referencia) AS mes_referencia_folha_max,
            COUNT(DISTINCT mes_referencia) AS qtd_referencias_folha
        FROM auxbr
        GROUP BY codigo_ibge, uf, municipio, competencia
    """, con)

    consulta["competencia"] = pd.to_datetime(consulta["competencia"])
    consulta["programa"] = "AUXILIO_BRASIL"
    consulta["fase_programa"] = "AUXILIO_BRASIL"
    consulta["familias_beneficiarias"] = pd.NA
    consulta["valor_total_repassado"] = pd.NA
    consulta["valor_medio_beneficio"] = pd.NA
    consulta["valor_disponibilizado"] = pd.NA
    consulta["referencia_temporal"] = "mes_competencia_parcela"

    destino = INTERMEDIARIOS / "auxilio_brasil_municipal.parquet"
    consulta.to_parquet(destino, index=False, compression="zstd")
    print(f"   Auxilio Brasil: {len(consulta):,} linhas municipais-mensais.")
    return consulta


# ============================================================
# 3. AUXILIO EMERGENCIAL - LEITURA EM BLOCOS + SQLITE
# ============================================================

def processar_auxilio_emergencial(con):
    print("\n[3/3] Processando Auxilio Emergencial em blocos...")

    colunas = [
        "codigo_municipio_ibge",
        "mes_disponibilizacao",
        "valor_beneficio",
        "uf",
        "nome_municipio"
    ]

    total_linhas = 0
    ultimo_bloco = preparar_checkpoint(
        con, "auxilio_emergencial", "auxem", ARQ_AE, AUXEM_VERSION
    )

    leitor = pd.read_csv(
        ARQ_AE,
        usecols=colunas,
        dtype="string",
        encoding="utf-8-sig",
        chunksize=CHUNK_SIZE,
        low_memory=True
    )

    for numero, bloco in enumerate(leitor, start=1):
        total_linhas += len(bloco)

        if numero <= ultimo_bloco:
            if numero % 100 == 0:
                print(f"   Retomada: pulando bloco ja confirmado {numero:,}.")
            continue

        bloco["competencia"] = converter_aaaamm(
            bloco["mes_disponibilizacao"]
        )
        bloco["codigo_ibge"] = (
            bloco["codigo_municipio_ibge"]
            .str.replace(r"\.0$", "", regex=True)
            .str.zfill(7)
        )
        bloco["uf"] = bloco["uf"].str.upper().str.strip()
        bloco["municipio"] = bloco["nome_municipio"].str.strip()
        bloco["valor"] = converter_valor(bloco["valor_beneficio"])

        bloco = bloco[
            bloco["competencia"].between("2015-01-01", "2024-12-01")
        ].dropna(subset=["codigo_ibge", "competencia"])

        agrupado = (
            bloco.groupby(
                ["codigo_ibge", "uf", "municipio", "competencia"],
                dropna=False
            )
            .agg(
                valor=("valor", lambda x: x.sum(min_count=1)),
                registros=("valor", "size")
            )
            .reset_index()
        )

        registros = [
            (
                r.codigo_ibge, r.uf, r.municipio,
                r.competencia.strftime("%Y-%m-%d"),
                None if pd.isna(r.valor) else float(r.valor),
                int(r.registros)
            )
            for r in agrupado.itertuples(index=False)
        ]

        con.executemany("""
            INSERT INTO auxem (
                codigo_ibge, uf, municipio, competencia, valor, registros
            )
            VALUES (?, ?, ?, ?, ?, ?)
            ON CONFLICT(codigo_ibge, competencia)
            DO UPDATE SET
                valor = CASE
                    WHEN auxem.valor IS NULL THEN excluded.valor
                    WHEN excluded.valor IS NULL THEN auxem.valor
                    ELSE auxem.valor + excluded.valor
                END,
                registros = auxem.registros + excluded.registros
        """, registros)
        confirmar_checkpoint(con, "auxilio_emergencial", numero)
        con.commit()

        print(
            f"   Bloco {numero}: {total_linhas:,} linhas lidas; "
            f"{len(agrupado):,} grupos agregados."
        )

    consulta = pd.read_sql_query("""
        SELECT
            codigo_ibge,
            uf,
            municipio,
            competencia,
            valor AS valor_disponibilizado,
            registros AS qtd_registros_parcela
        FROM auxem
    """, con)

    consulta["competencia"] = pd.to_datetime(consulta["competencia"])
    consulta["programa"] = "AUXILIO_EMERGENCIAL"
    consulta["fase_programa"] = "AUXILIO_EMERGENCIAL"
    consulta["familias_beneficiarias"] = pd.NA
    consulta["valor_total_repassado"] = pd.NA
    consulta["valor_medio_beneficio"] = pd.NA
    consulta["valor_parcelas_registradas"] = pd.NA
    consulta["mes_referencia_folha_min"] = pd.NA
    consulta["mes_referencia_folha_max"] = pd.NA
    consulta["qtd_referencias_folha"] = pd.NA
    consulta["referencia_temporal"] = "mes_disponibilizacao"

    destino = INTERMEDIARIOS / "auxilio_emergencial_municipal.parquet"
    consulta.to_parquet(destino, index=False, compression="zstd")
    print(f"   Auxilio Emergencial: {len(consulta):,} linhas municipais-mensais.")
    return consulta


# ============================================================
# 4. CONSOLIDAR BASE MENSAL
# ============================================================

COLUNAS_FINAIS = [
    "codigo_ibge", "uf", "municipio", "competencia",
    "programa", "fase_programa",
    "valor_total_repassado",
    "valor_parcelas_registradas",
    "valor_disponibilizado",
    "familias_beneficiarias",
    "valor_medio_beneficio",
    "qtd_registros_parcela",
    "mes_referencia_folha_min",
    "mes_referencia_folha_max",
    "qtd_referencias_folha",
    "referencia_temporal"
]


def consolidar_mensal(bases):
    mensal = pd.concat(bases, ignore_index=True, sort=False)

    for coluna in COLUNAS_FINAIS:
        if coluna not in mensal.columns:
            mensal[coluna] = pd.NA

    mensal = mensal[COLUNAS_FINAIS].copy()
    mensal["ano"] = mensal["competencia"].dt.year
    mensal["mes"] = mensal["competencia"].dt.month

    chaves = ["codigo_ibge", "competencia", "programa"]
    if mensal.duplicated(chaves).any():
        duplicados = mensal[mensal.duplicated(chaves, keep=False)]
        duplicados.to_csv(
            LOGS / "duplicidades_base_mensal.csv",
            index=False,
            encoding="utf-8-sig"
        )
        raise ValueError(
            "Duplicidades na base mensal. Consulte logs/duplicidades_base_mensal.csv."
        )

    mensal = mensal.sort_values(chaves).reset_index(drop=True)

    destino = FINAIS / "transferencias_municipio_competencia.parquet"
    mensal.to_parquet(destino, index=False, compression="zstd")
    print(f"\nBase mensal gerada: {len(mensal):,} linhas.")
    return mensal


# ============================================================
# 5. CONSOLIDAR BASE ANUAL
# ============================================================

def consolidar_anual(mensal):
    monetarias = [
        "valor_total_repassado",
        "valor_parcelas_registradas",
        "valor_disponibilizado"
    ]

    chaves = [
        "codigo_ibge", "uf", "municipio",
        "programa", "fase_programa", "ano"
    ]

    agregacoes = {
        "meses_com_dados": ("competencia", "nunique"),
        "familias_media_anual": ("familias_beneficiarias", "mean"),
        "familias_meses_observados": ("familias_beneficiarias", "count"),
        "qtd_registros_parcela_anual": ("qtd_registros_parcela", "sum")
    }

    for coluna in monetarias:
        agregacoes[f"{coluna}_anual"] = (
            coluna, lambda s: s.sum(min_count=1)
        )

    anual = (
        mensal.sort_values("competencia")
        .groupby(chaves, dropna=False)
        .agg(**agregacoes)
        .reset_index()
    )

    # O valor de dezembro deve ser extraido apenas da observacao de dezembro.
    dez = mensal[mensal["mes"] == 12][
        chaves + ["familias_beneficiarias"]
    ].rename(columns={
        "familias_beneficiarias": "familias_beneficiarias_dezembro"
    })

    anual = anual.merge(
        dez,
        on=chaves,
        how="left"
    )

    destino = FINAIS / "transferencias_municipio_ano.parquet"
    anual.to_parquet(destino, index=False, compression="zstd")

    print(f"Base anual gerada: {len(anual):,} linhas.")
    return anual


# ============================================================
# 6. EXECUCAO
# ============================================================

def main():
    exigir_arquivos()

    # Preserva o banco temporario para permitir retomada por checkpoint.

    print("Obtendo tabela oficial SIAFI-IBGE do Tesouro Nacional...")
    mapa_siafi = obter_mapa_siafi_ibge()

    con = criar_conexao()

    try:
        pbf = processar_pbf()
        auxbr = processar_auxilio_brasil(con, mapa_siafi)
        auxem = processar_auxilio_emergencial(con)

        mensal = consolidar_mensal([pbf, auxbr, auxem])
        anual = consolidar_anual(mensal)

        # Relatorio simples de cobertura por programa e ano
        cobertura = (
            mensal.groupby(["programa", "ano"])
            .agg(
                municipios=("codigo_ibge", "nunique"),
                competencias=("competencia", "nunique"),
                registros=("codigo_ibge", "size")
            )
            .reset_index()
        )
        cobertura.to_csv(
            LOGS / "cobertura_programa_ano.csv",
            index=False,
            encoding="utf-8-sig"
        )

        print("\nPROCESSAMENTO CONCLUIDO.")
        print("Arquivos finais:")
        print(FINAIS / "transferencias_municipio_competencia.parquet")
        print(FINAIS / "transferencias_municipio_ano.parquet")
        print("\nObservacoes metodologicas:")
        print("- Auxilio Brasil: parcelas registradas, nao saques.")
        print("- Auxilio Emergencial: valores disponibilizados.")
        print("- Auxilio Emergencial: arquivo sem observacao;")
        print("  nao foi possivel identificar devolucoes ou retencoes.")
        print("- NIS nao foi contado como familia.")
        print("- Auxilio Brasil: municipio convertido pelo codigo SIAFI oficial.")
        print("- Codigos SIAFI sem correspondencia ficam em logs/.")

    finally:
        con.close()


if __name__ == "__main__":
    main()
