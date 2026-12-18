# -*- coding: utf-8 -*-
"""Consolida as fontes municipais do CadÚnico em painel mensal e anual.

Execute na raiz do projeto (a pasta que contém visdata/, misocial/, script/ etc.):
    python .\\script\\consolidar_cadunico.py

Saídas:
    dados_finais/cadunico_composicao_municipio_mes.parquet (+ CSV)
    dados_finais/cadunico_composicao_municipio_ano.parquet (+ CSV)
    dados_finais/inventario_arquivos.csv
    dados_finais/pendencias_execucao.txt
    dados_finais/cobertura_mensal_por_ano.csv

O script preserva as competências mensais. A base anual é derivada da mensal:
- indicadores de estoque: dezembro de cada ano;
- fluxos financeiros identificados: soma anual somente quando há 12 meses
  não ausentes; também registra o número de meses observados e o valor de dezembro.
Não são criados zeros para ausências e não são somados estoques mensais.
"""
from __future__ import annotations

from pathlib import Path
from datetime import datetime
import hashlib
import csv
import json
import logging
import re
import sys
import unicodedata
from typing import Optional

import pandas as pd

SCRIPT_VERSION = "2.1.0-mensal-checkpoints"
ANOS_VALIDOS = set(range(2015, 2023))
CHAVES = ["codigo_ibge_6", "ano", "mes", "anomes"]
PASTAS_EXCLUIDAS = {
    ".venv", "venv", "env", ".git", "__pycache__", "dados_finais",
    "dados_padronizados", "checkpoints", "script", "node_modules"
}

ROOT = Path(__file__).resolve().parent.parent
OUT = ROOT / "dados_finais"
PAD = ROOT / "dados_padronizados"
CHK = ROOT / "checkpoints"
CACHE = CHK / "processados"
LOG_DIR = CHK / "logs"
for pasta in (OUT, PAD, CHK, CACHE, LOG_DIR):
    pasta.mkdir(parents=True, exist_ok=True)

RUN_ID = datetime.now().strftime("%Y%m%d_%H%M%S")
LOG_FILE = LOG_DIR / f"consolidacao_{RUN_ID}.log"
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
    handlers=[logging.FileHandler(LOG_FILE, encoding="utf-8"), logging.StreamHandler(sys.stdout)],
)
logger = logging.getLogger("cadunico")
MANIFEST_PATH = CHK / "manifest.json"


def normalizar_nome(valor: object) -> str:
    s = str(valor).strip().lower()
    s = unicodedata.normalize("NFKD", s).encode("ascii", "ignore").decode("ascii")
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


def codigo_municipal_6(valor: object) -> Optional[str]:
    if pd.isna(valor):
        return None
    s = str(valor).strip()
    # Evita transformar o sufixo decimal .0 em parte do código.
    s = re.sub(r"\.0+$", "", s)
    digitos = re.sub(r"\D", "", s)
    if not digitos:
        return None
    if len(digitos) == 7:
        # Código oficial IBGE de 7 dígitos: os seis primeiros identificam o município.
        digitos = digitos[:6]
    elif len(digitos) < 6:
        digitos = digitos.zfill(6)
    elif len(digitos) > 7:
        return None
    return digitos if len(digitos) == 6 else None


def parse_competencia(valor: object) -> tuple[Optional[int], Optional[int]]:
    """Aceita AAAAMM, AAAA-MM, MM/AAAA, AAAA-MM-DD e valores numéricos AAAAMM.0."""
    if pd.isna(valor):
        return None, None
    s = str(valor).strip()
    if not s:
        return None, None
    # Remove horário e parte decimal de números representados como float.
    s = re.sub(r"\.0+$", "", s)
    m = re.search(r"(?<!\d)(20\d{2})[-/.](\d{1,2})(?:[-/.]\d{1,2})?(?!\d)", s)
    if m:
        ano, mes = int(m.group(1)), int(m.group(2))
    else:
        m = re.search(r"(?<!\d)(\d{1,2})/(20\d{2})(?!\d)", s)
        if m:
            mes, ano = int(m.group(1)), int(m.group(2))
        else:
            d = re.sub(r"\D", "", s)
            if len(d) == 6 and d.startswith("20"):
                ano, mes = int(d[:4]), int(d[4:6])
            elif len(d) == 8 and d.startswith("20"):
                ano, mes = int(d[:4]), int(d[4:6])
            else:
                return None, None
    if ano not in ANOS_VALIDOS or mes < 1 or mes > 12:
        return None, None
    return ano, mes


def parse_competencia_serie(serie: pd.Series) -> tuple[pd.Series, pd.Series]:
    """Versão vetorizada do parser para arquivos grandes."""
    s = serie.astype("string").str.strip().str.replace(r"\.0+$", "", regex=True)
    ano = pd.Series(pd.NA, index=s.index, dtype="Int64")
    mes = pd.Series(pd.NA, index=s.index, dtype="Int64")

    # AAAA-MM, AAAA/MM, AAAA-MM-DD
    ext_ano_mes = s.str.extract(r"^(20\d{2})[-/.](\d{1,2})(?:[-/.]\d{1,2})?$")
    mask = ext_ano_mes[0].notna()
    ano.loc[mask] = pd.to_numeric(ext_ano_mes.loc[mask, 0], errors="coerce").astype("Int64")
    mes.loc[mask] = pd.to_numeric(ext_ano_mes.loc[mask, 1], errors="coerce").astype("Int64")

    # MM/AAAA
    ext_mes_ano = s.str.extract(r"^(\d{1,2})/(20\d{2})$")
    mask = ano.isna() & ext_mes_ano[0].notna()
    ano.loc[mask] = pd.to_numeric(ext_mes_ano.loc[mask, 1], errors="coerce").astype("Int64")
    mes.loc[mask] = pd.to_numeric(ext_mes_ano.loc[mask, 0], errors="coerce").astype("Int64")

    # AAAAMM ou AAAAMMDD, inclusive quando a origem numérica vem como texto.
    digitos = s.str.replace(r"\D", "", regex=True)
    mask = ano.isna() & digitos.str.len().isin([6, 8]) & digitos.str.startswith("20", na=False)
    ano.loc[mask] = pd.to_numeric(digitos.loc[mask].str.slice(0, 4), errors="coerce").astype("Int64")
    mes.loc[mask] = pd.to_numeric(digitos.loc[mask].str.slice(4, 6), errors="coerce").astype("Int64")

    invalido = ~ano.isin(ANOS_VALIDOS) | ~mes.between(1, 12)
    ano.loc[invalido] = pd.NA
    mes.loc[invalido] = pd.NA
    return ano, mes


def converter_numerico(serie: pd.Series) -> pd.Series:
    """Converte números com ponto decimal ou padrão brasileiro sem converter vazio em zero."""
    s = serie.astype("string").str.strip()
    s = s.replace({"": pd.NA, "nan": pd.NA, "None": pd.NA, "<NA>": pd.NA, "-": pd.NA})
    tem_virgula_e_ponto = s.str.contains(",", na=False) & s.str.contains(r"\.", na=False)
    s.loc[tem_virgula_e_ponto] = (
        s.loc[tem_virgula_e_ponto].str.replace(".", "", regex=False).str.replace(",", ".", regex=False)
    )
    so_virgula = s.str.contains(",", na=False) & ~s.str.contains(r"\.", na=False)
    s.loc[so_virgula] = s.loc[so_virgula].str.replace(",", ".", regex=False)
    return pd.to_numeric(s, errors="coerce")


def ler_arquivo(caminho: Path) -> pd.DataFrame:
    """Lê CSV/TXT com detecção simples do delimitador e usa o parser C, mais rápido."""
    erros = []
    for encoding in ("utf-8-sig", "utf-8", "cp1252", "latin1"):
        try:
            with open(caminho, "r", encoding=encoding, errors="strict", newline="") as arquivo:
                amostra = arquivo.read(12000)
            try:
                delimitador = csv.Sniffer().sniff(amostra, delimiters=",;\t|").delimiter
            except csv.Error:
                delimitador = ","
            df = pd.read_csv(
                caminho, sep=delimitador, engine="c", encoding=encoding, dtype="string",
                on_bad_lines="warn", skipinitialspace=True, low_memory=False,
            )
            if len(df.columns) > 1:
                return df
            erros.append(f"{encoding}: apenas uma coluna detectada com delimitador {delimitador!r}")
        except Exception as exc:
            erros.append(f"{encoding}: {exc}")
    # Último recurso para arquivos fora dos delimitadores usuais.
    try:
        return pd.read_csv(caminho, sep=None, engine="python", encoding="latin1", dtype="string", on_bad_lines="warn")
    except Exception as exc:
        erros.append(f"fallback python: {exc}")
    raise ValueError("Falha de leitura. " + " | ".join(erros))


def localizar_coluna(colunas: list[str], candidatos: set[str]) -> Optional[str]:
    nomes = {c: normalizar_nome(c) for c in colunas}
    for original, normalizado in nomes.items():
        if normalizado in candidatos:
            return original
    return None


def identificar_metricas(colunas: list[str]) -> dict[str, str]:
    """Retorna {coluna original: nome padronizado}; só reconhece dicionários previstos."""
    norm = {c: normalizar_nome(c) for c in colunas}
    metricas: dict[str, str] = {}

    # VIS DATA — total de famílias e pessoas e faixas de renda familiar TOTAL.
    for c, n in norm.items():
        if "numero_total_de_familias_cadastradas_no_cadastro_unico" in n:
            metricas[c] = "vis_familias_cadastradas_total"
        elif "numero_total_de_pessoas_cadastradas_no_cadastro_unico" in n:
            metricas[c] = "vis_pessoas_cadastradas_total"
        elif "renda_total" in n and "ate_1" in n:
            metricas[c] = "vis_familias_renda_total_ate_1_sm"
        elif "renda_total" in n and "entre_1_e_2" in n:
            metricas[c] = "vis_familias_renda_total_1_a_2_sm"
        elif "renda_total" in n and "entre_2_e_3" in n:
            metricas[c] = "vis_familias_renda_total_2_a_3_sm"
        elif "renda_total" in n and ("maior_que_3" in n or "acima_de_3" in n):
            metricas[c] = "vis_familias_renda_total_acima_3_sm"

    # MI Social — renda familiar per capita no CadÚnico.
    renda_pc = {
        "qtd_fam_ext_pob": "cadunico_familias_extrema_pobreza_pc",
        "qtd_fam_pob": "cadunico_familias_pobreza_pc",
        "qtd_fam_baixa_renda": "cadunico_familias_baixa_renda_pc",
        "qtd_fam_acima_meio_sm": "cadunico_familias_acima_meio_sm_pc",
    }
    for c, n in norm.items():
        if n in renda_pc:
            metricas[c] = renda_pc[n]

    # Bolsa Família — famílias beneficiárias e valor efetivamente repassado.
    pbf_familias = {
        "qtd_familias_beneficiarias_bolsa_familia": "pbf_familias_beneficiarias",
        "valor_repassado_bolsa_familia": "pbf_valor_repassado_mensal",
    }
    for c, n in norm.items():
        if n in pbf_familias:
            metricas[c] = pbf_familias[n]

    # Bolsa Família — benefícios por tipo (quantidades de benefícios, não pessoas/famílias).
    for c, n in norm.items():
        if n in {"qtd_ben_bas", "qtd_ben_var", "qtd_ben_bvj", "qtd_ben_bvn", "qtd_ben_bvg", "qtd_ben_bsp"}:
            metricas[c] = "pbf_beneficios_" + n.removeprefix("qtd_ben_")

    # Auxílio Brasil — preserva as variáveis PAB identificadas no arquivo original.
    for c, n in norm.items():
        if n.startswith("pab_"):
            metricas[c] = "auxilio_brasil_" + n

    # IGD-M — valor calculado/taxas.
    igdm_calculado = {
        "tx_acomp_freq_escol": "igdm_taxa_acomp_frequencia_escolar",
        "tx_acomp_agenda_saude": "igdm_taxa_acomp_agenda_saude",
        "tx_atual_cad": "igdm_taxa_atualizacao_cadastral",
        "igdm": "igdm_indice",
    }
    for c, n in norm.items():
        if n in igdm_calculado:
            metricas[c] = igdm_calculado[n]

    # IGD-M — variáveis financeiras e de gestão.
    for c, n in norm.items():
        if n in {
            "vl_cal_sem_icent", "prop_fam_em_desc_cond_acom", "gst_mun_sigpbf_at_menos_1",
            "vl_tot_incent", "vl_cal_com_incent", "teto_rep_igdm", "vl_rep_mes", "mt_imp_rep",
        }:
            metricas[c] = "igdm_" + n

    return metricas


def listar_arquivos_entrada() -> list[Path]:
    arquivos = []
    for p in ROOT.rglob("*"):
        if not p.is_file() or p.suffix.lower() not in {".csv", ".txt"}:
            continue
        rel_parts = {parte.lower() for parte in p.relative_to(ROOT).parts}
        if rel_parts & PASTAS_EXCLUIDAS:
            continue
        arquivos.append(p)
    return sorted(arquivos)


def carregar_manifesto() -> dict:
    if MANIFEST_PATH.exists():
        try:
            return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))
        except Exception:
            logger.warning("Manifesto corrompido; será recriado. Os checkpoints existentes não serão apagados.")
    return {"script_version": SCRIPT_VERSION, "files": {}}


def salvar_manifesto(manifesto: dict) -> None:
    tmp = MANIFEST_PATH.with_suffix(".tmp")
    tmp.write_text(json.dumps(manifesto, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp.replace(MANIFEST_PATH)


def hash_caminho(caminho_relativo: str) -> str:
    return hashlib.sha1(caminho_relativo.encode("utf-8")).hexdigest()[:16]


def processar_arquivo(caminho: Path, manifesto: dict) -> tuple[Optional[pd.DataFrame], dict]:
    relativo = str(caminho.relative_to(ROOT))
    stat = caminho.stat()
    assinatura = {"size": stat.st_size, "mtime_ns": stat.st_mtime_ns, "script_version": SCRIPT_VERSION}
    cache_path = CACHE / f"{hash_caminho(relativo)}.parquet"
    registro_antigo = manifesto.get("files", {}).get(relativo, {})

    if registro_antigo.get("signature") == assinatura and cache_path.exists():
        try:
            cached = pd.read_parquet(cache_path)
            logger.info("CHECKPOINT reutilizado: %s (%s linhas)", relativo, len(cached))
            return cached, {
                "arquivo": relativo, "linhas_origem": registro_antigo.get("linhas_origem", ""),
                "linhas_validas": len(cached), "municipios": cached["codigo_ibge_6"].nunique() if not cached.empty else 0,
                "periodo_inicial": cached["anomes"].min() if not cached.empty else "",
                "periodo_final": cached["anomes"].max() if not cached.empty else "",
                "metricas": ";".join(registro_antigo.get("metricas", [])),
                "status": "checkpoint_reutilizado", "observacao": "",
            }
        except Exception as exc:
            logger.warning("Não foi possível ler checkpoint de %s: %s. Reprocessando.", relativo, exc)

    logger.info("Lendo: %s", relativo)
    df = ler_arquivo(caminho)
    colunas = list(df.columns)
    codigo_col = localizar_coluna(colunas, {"ibge", "codigo_ibge", "codigo", "cod_municipio", "codigo_municipio"})
    data_col = localizar_coluna(colunas, {"anomes", "anomes_s", "referencia", "data_referencia", "mes_referencia", "competencia"})
    metricas = identificar_metricas(colunas)

    if not codigo_col or not data_col or not metricas:
        return None, {
            "arquivo": relativo, "linhas_origem": len(df), "linhas_validas": 0, "municipios": 0,
            "periodo_inicial": "", "periodo_final": "", "metricas": ";".join(metricas.values()),
            "status": "nao_reconhecido", "observacao": f"Código={codigo_col}; competência={data_col}; métricas={len(metricas)}",
        }

    d = pd.DataFrame()
    d["codigo_ibge_6"] = df[codigo_col].map(codigo_municipal_6)
    d["ano"], d["mes"] = parse_competencia_serie(df[data_col])
    ano_texto = d["ano"].astype("string")
    mes_texto = d["mes"].astype("string").str.zfill(2)
    d["anomes"] = ano_texto + mes_texto

    invalidos = d["codigo_ibge_6"].isna() | d["ano"].isna() | d["mes"].isna()
    n_invalidos = int(invalidos.sum())
    d = d.loc[~invalidos].copy()
    for original, padronizada in metricas.items():
        if padronizada == "igdm_mt_imp_rep":
            # Campo potencialmente categórico/codificado; preserva o conteúdo original.
            valores = df.loc[d.index, original].astype("string").str.strip()
            d[padronizada] = valores.replace({"": pd.NA, "nan": pd.NA, "None": pd.NA})
        else:
            d[padronizada] = converter_numerico(df.loc[d.index, original])

    # Acrescenta município e UF quando presentes (normalmente nos arquivos do VIS DATA).
    municipio_col = localizar_coluna(colunas, {"unidade_territorial", "municipio", "nome_municipio"})
    uf_col = localizar_coluna(colunas, {"uf", "sigla_uf"})
    if municipio_col:
        d["municipio"] = df.loc[d.index, municipio_col].astype("string").str.strip()
    if uf_col:
        d["uf"] = df.loc[d.index, uf_col].astype("string").str.strip()

    # Duplicatas idênticas podem ser descartadas. Conflitos são excluídos deste arquivo e reportados.
    metric_cols = list(dict.fromkeys(metricas.values()))
    value_cols = metric_cols + [c for c in ("municipio", "uf") if c in d.columns]
    # A deduplicação considera os indicadores, não diferenças de grafia no nome do município.
    d = d.drop_duplicates(subset=CHAVES + metric_cols)
    contagem = d.groupby(CHAVES, dropna=False).size()
    chaves_conflitantes = contagem[contagem > 1].index
    n_conflitos = len(chaves_conflitantes)
    if n_conflitos:
        idx = pd.MultiIndex.from_frame(d[CHAVES])
        d = d.loc[~idx.isin(chaves_conflitantes)].copy()

    # Salva checkpoint individual antes de avançar ao arquivo seguinte.
    tmp_cache = cache_path.with_suffix(".tmp.parquet")
    d.to_parquet(tmp_cache, index=False)
    tmp_cache.replace(cache_path)

    observacoes = []
    if n_invalidos:
        observacoes.append(f"{n_invalidos} linhas com código ou competência inválidos foram descartadas")
    if n_conflitos:
        observacoes.append(f"{n_conflitos} chaves município-competência com duplicidade conflitante foram excluídas")
    obs = "; ".join(observacoes)
    manifesto.setdefault("files", {})[relativo] = {
        "signature": assinatura, "cache": str(cache_path.relative_to(ROOT)),
        "linhas_origem": int(len(df)), "metricas": metric_cols, "status": "processado",
    }
    salvar_manifesto(manifesto)

    logger.info("Concluído: %s | %s linhas válidas | %s municípios", relativo, len(d), d["codigo_ibge_6"].nunique())
    return d, {
        "arquivo": relativo, "linhas_origem": len(df), "linhas_validas": len(d),
        "municipios": d["codigo_ibge_6"].nunique() if not d.empty else 0,
        "periodo_inicial": d["anomes"].min() if not d.empty else "",
        "periodo_final": d["anomes"].max() if not d.empty else "",
        "metricas": ";".join(metric_cols), "status": "processado_com_pendencias" if obs else "processado",
        "observacao": obs,
    }


def consolidar_metricas(partes: list[pd.DataFrame], pendencias: list[str]) -> pd.DataFrame:
    """Combina arquivos por métrica e chave. Conflitos nunca são somados nem escolhidos silenciosamente."""
    por_metrica: dict[str, list[pd.DataFrame]] = {}
    metadados: list[pd.DataFrame] = []
    for df in partes:
        if df is None or df.empty:
            continue
        meta_cols = [c for c in ("municipio", "uf") if c in df.columns]
        if meta_cols:
            metadados.append(df[CHAVES + meta_cols])
        for col in df.columns:
            if col in CHAVES or col in {"municipio", "uf"}:
                continue
            por_metrica.setdefault(col, []).append(df[CHAVES + [col]])

    frames = []
    for metrica, lista in por_metrica.items():
        unido = pd.concat(lista, ignore_index=True)
        unido = unido.dropna(subset=[metrica])
        if unido.empty:
            continue
        # valores iguais repetidos entre arquivos: mantém uma ocorrência.
        nunique = unido.groupby(CHAVES)[metrica].nunique(dropna=True)
        conflitos = nunique[nunique > 1].index
        if len(conflitos):
            pendencias.append(f"{metrica}: {len(conflitos)} chaves município-competência têm valores conflitantes entre arquivos; valores dessas chaves foram deixados ausentes.")
            ix = pd.MultiIndex.from_frame(unido[CHAVES])
            unido = unido.loc[~ix.isin(conflitos)]
        unido = unido.drop_duplicates(subset=CHAVES, keep="first")
        frames.append(unido)

    if not frames:
        raise RuntimeError("Nenhuma métrica reconhecida foi processada. Verifique caminhos, arquivos e cabeçalhos.")

    base = frames[0]
    for f in frames[1:]:
        base = base.merge(f, on=CHAVES, how="outer", validate="one_to_one")

    # Consolida município/UF como atributos descritivos quando disponíveis.
    if metadados:
        meta = pd.concat(metadados, ignore_index=True)
        for col in ("municipio", "uf"):
            if col in meta.columns:
                m = meta[CHAVES + [col]].dropna(subset=[col]).drop_duplicates()
                nunique = m.groupby(CHAVES)[col].nunique()
                conflito = nunique[nunique > 1].index
                if len(conflito):
                    pendencias.append(f"Metadado {col}: {len(conflito)} chaves com nomes/UF divergentes; foi mantido o primeiro valor não conflitante quando disponível.")
                    idx = pd.MultiIndex.from_frame(m[CHAVES])
                    m = m.loc[~idx.isin(conflito)]
                m = m.drop_duplicates(CHAVES)
                base = base.merge(m, on=CHAVES, how="left", validate="one_to_one")

    return base.sort_values(["codigo_ibge_6", "ano", "mes"]).reset_index(drop=True)


def construir_base_anual(mensal: pd.DataFrame, metricas: list[str], pendencias: list[str]) -> pd.DataFrame:
    """Deriva painel anual: dezembro para estoques; soma anual com 12 meses para fluxos."""
    chaves_anuais = mensal[["codigo_ibge_6", "ano"]].drop_duplicates().copy()

    fluxos = [
        m for m in metricas
        if (
            "valor_repassado_mensal" in m
            or ("valor_pago" in m and "valor_medio" not in m)
            or m == "igdm_vl_rep_mes"
        )
    ]

    dez = mensal.loc[mensal["mes"] == 12].copy()
    # Para fluxos financeiros, o valor de dezembro terá uma coluna própria; não manter
    # a coluna mensal sem sufixo para evitar ambiguidade na base anual.
    colunas_flow = [m for m in fluxos if m in dez.columns]
    anual = chaves_anuais.merge(
        dez.drop(columns=["mes", "anomes"] + colunas_flow, errors="ignore"),
        on=["codigo_ibge_6", "ano"], how="left", validate="one_to_one"
    )

    for metrica in fluxos:
        if metrica not in mensal.columns:
            continue
        resumo = mensal.groupby(["codigo_ibge_6", "ano"])[metrica].agg(
            total_disponivel=lambda s: s.sum(min_count=1),
            meses_com_dados=lambda s: int(s.notna().sum()),
        ).reset_index()
        resumo[f"{metrica}_total_anual"] = resumo["total_disponivel"].where(
            resumo["meses_com_dados"] == 12
        )
        resumo[f"{metrica}_meses_com_dados"] = resumo["meses_com_dados"]
        resumo = resumo.drop(columns=["total_disponivel", "meses_com_dados"])

        dez_fluxo = dez[["codigo_ibge_6", "ano", metrica]].rename(
            columns={metrica: f"{metrica}_dezembro"}
        )
        anual = anual.merge(resumo, on=["codigo_ibge_6", "ano"], how="left", validate="one_to_one")
        anual = anual.merge(dez_fluxo, on=["codigo_ibge_6", "ano"], how="left", validate="one_to_one")

        incompletos = int((resumo[f"{metrica}_meses_com_dados"].fillna(0) < 12).sum())
        if incompletos:
            pendencias.append(
                f"{metrica}: {incompletos} município-anos sem 12 meses observados; total anual não foi calculado nesses casos."
            )

    # Anualização de município/UF a partir de dezembro; na falta, usa o primeiro
    # metadado não ausente do município naquele ano.
    for col in ("municipio", "uf"):
        if col in anual.columns:
            fallback = mensal.sort_values("mes").dropna(subset=[col]).drop_duplicates(
                ["codigo_ibge_6", "ano"]
            )[["codigo_ibge_6", "ano", col]]
            fallback = fallback.rename(columns={col: f"{col}_fallback"})
            anual = anual.merge(fallback, on=["codigo_ibge_6", "ano"], how="left", validate="one_to_one")
            anual[col] = anual[col].fillna(anual[f"{col}_fallback"])
            anual = anual.drop(columns=[f"{col}_fallback"])

    return anual.sort_values(["codigo_ibge_6", "ano"]).reset_index(drop=True)


def gravar_csv_e_parquet(df: pd.DataFrame, nome: str) -> None:
    csv_path = OUT / f"{nome}.csv"
    pq_path = OUT / f"{nome}.parquet"
    df.to_csv(csv_path, index=False, encoding="utf-8-sig")
    tmp = pq_path.with_suffix(".tmp.parquet")
    df.to_parquet(tmp, index=False)
    tmp.replace(pq_path)
    logger.info("Saída gravada: %s e %s", csv_path.name, pq_path.name)


def main() -> int:
    logger.info("Início da consolidação | versão %s | raiz=%s", SCRIPT_VERSION, ROOT)
    arquivos = listar_arquivos_entrada()
    if not arquivos:
        logger.error("Nenhum CSV/TXT foi encontrado nas pastas de entrada.")
        return 2
    logger.info("Arquivos de entrada localizados: %s", len(arquivos))

    manifesto = carregar_manifesto()
    partes: list[pd.DataFrame] = []
    inventario: list[dict] = []
    pendencias: list[str] = []

    for i, caminho in enumerate(arquivos, start=1):
        logger.info("Arquivo %s/%s", i, len(arquivos))
        try:
            dados, registro = processar_arquivo(caminho, manifesto)
            inventario.append(registro)
            if dados is not None and not dados.empty:
                partes.append(dados)
            elif registro.get("status") == "nao_reconhecido":
                pendencias.append(f"Arquivo não reconhecido: {registro['arquivo']} — {registro['observacao']}")
        except Exception as exc:
            relativo = str(caminho.relative_to(ROOT))
            logger.exception("Erro no arquivo %s", relativo)
            inventario.append({
                "arquivo": relativo, "linhas_origem": "", "linhas_validas": 0, "municipios": 0,
                "periodo_inicial": "", "periodo_final": "", "metricas": "", "status": "erro",
                "observacao": str(exc),
            })
            pendencias.append(f"Erro ao processar {relativo}: {type(exc).__name__}: {exc}")

    if not partes:
        pd.DataFrame(inventario).to_csv(OUT / "inventario_arquivos.csv", index=False, encoding="utf-8-sig")
        (OUT / "pendencias_execucao.txt").write_text("\n".join(pendencias) or "Nenhum arquivo reconhecido.", encoding="utf-8")
        logger.error("Nenhuma base reconhecida. Consulte inventario_arquivos.csv e o log.")
        return 2

    mensal = consolidar_metricas(partes, pendencias)
    # Converte tipos numéricos já na saída, mantendo chave municipal como texto.
    mensal["codigo_ibge_6"] = mensal["codigo_ibge_6"].astype("string")
    mensal["anomes"] = mensal["anomes"].astype("string")
    metricas = [c for c in mensal.columns if c not in CHAVES + ["municipio", "uf"]]
    anual = construir_base_anual(mensal, metricas, pendencias)

    gravar_csv_e_parquet(mensal, "cadunico_composicao_municipio_mes")
    gravar_csv_e_parquet(anual, "cadunico_composicao_municipio_ano")

    inventario_df = pd.DataFrame(inventario)
    inventario_df.to_csv(OUT / "inventario_arquivos.csv", index=False, encoding="utf-8-sig")

    cobertura = mensal.groupby("ano").agg(
        competencias_observadas=("anomes", "nunique"),
        municipios_observados=("codigo_ibge_6", "nunique"),
        primeiro_mes=("anomes", "min"),
        ultimo_mes=("anomes", "max"),
        linhas_municipio_competencia=("codigo_ibge_6", "size"),
    ).reset_index()
    cobertura.to_csv(OUT / "cobertura_mensal_por_ano.csv", index=False, encoding="utf-8-sig")

    texto_pendencias = [
        "RELATÓRIO DE PENDÊNCIAS — CONSOLIDAÇÃO CADÚNICO",
        f"Execução: {RUN_ID}",
        f"Versão do script: {SCRIPT_VERSION}",
        "",
        "A base mensal preserva as competências encontradas nas fontes; não se presume que cada município tenha 96 meses.",
        "A base anual utiliza dezembro para estoques. Fluxos financeiros só recebem total anual quando há 12 meses com valor observado.",
        "Valores ausentes permanecem ausentes; não são convertidos em zero.",
        "",
    ] + (pendencias or ["Nenhuma pendência automática identificada. Isso não substitui validação metodológica da cobertura e dos dicionários."])
    (OUT / "pendencias_execucao.txt").write_text("\n".join(texto_pendencias), encoding="utf-8")

    resumo = (
        f"Concluído. Base mensal: {len(mensal):,} linhas, {mensal['codigo_ibge_6'].nunique():,} municípios, "
        f"{mensal['anomes'].nunique():,} competências distintas. Base anual: {len(anual):,} linhas."
    )
    logger.info(resumo)
    logger.info("Saídas: %s", OUT)
    logger.info("Log: %s", LOG_FILE)
    logger.info("A faixa etária/composição será incorporada em etapa separada quando o arquivo for recebido e validado.")
    print("\n" + resumo)
    print(f"Arquivos gerados em: {OUT}")
    print(f"Log/checkpoints em: {CHK}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
