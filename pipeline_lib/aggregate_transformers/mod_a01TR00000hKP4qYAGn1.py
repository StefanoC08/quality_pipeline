"""AGGREGATE reshape per WG Search Measurement - Page Quality Eval (a01TR00000hKP4qYAGn1).

Dati audit gia' pre-aggregati dal client, nessun grano per-job/per-rater. Ogni reporting
week vengono consegnati 3 workbook Excel (uno per workflow/market) nella cartella
"WE yyyy.mm.dd". I numeri rilevanti stanno nel tab "Overview", una riga per
(auditor_organization, batch_name):

    auditor_organization | queue | batch_name | total_audits | audits_passed | audits_failed | ... | pass_rate% | ...

Regola di business (fornita dal provider dati):
  - tenere solo auditor_organization == "facebook"
  - pass rate del workflow = SUM(audits_passed) / SUM(total_audits) sulle righe facebook del file
    (il filtro facebook esclude gia' la riga di totale "TOTAL (Prod)")

Viene prodotto SOLO `smr-workflow`: la sorgente non ha alcuna identita' contributor/rater,
quindi nessun report rater-level (smr-rater-label / uqv2-quality-rater) e, di conseguenza,
questo progetto non compare in CQR ne' nelle dashboard a livello rater. E' una conseguenza
del dato, non una mancanza.

Il workflow (market) NON e' presente nei dati - la colonna `queue` vale "production" per
tutte le righe - e va ricavato dal nome file: il token tra il prefisso fisso
"Search_Component_Page_Quality_" e il primo spazio, con '_' sostituito da '-'
(es. "...Quality_EN_IN - Audit Data 07_17_2026 - 07_24_2026.xlsx" -> "EN-IN").

Poiche' aggregate_engine concatena tutti i file di un livello in un unico DataFrame
perdendo il filename, questo modulo ri-globba da se' la cartella settimana (stesso
file_pattern dichiarato nel DSL) per attribuire una riga workflow per file - stesso
approccio di _load_pattern in mod_a01Hs00001q1a2VIAQ.py. Il `combined_df` passato
dall'engine e' ignorato di proposito: serve solo all'engine come gate "esiste almeno
un file questa settimana".
"""

import glob
import os
import re

import numpy as np
import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH

AUDITOR_ORG_KEEP = "facebook"
OVERVIEW_SHEET = "overview"                     # match case/space-insensitive
MARKET_PREFIX = "Search_Component_Page_Quality_"
DEFAULT_FILE_PATTERN = "*Audit Data*.xlsx"


def _norm(s):
    """Normalizza per confronti robusti: collassa gli spazi, strip, lowercase."""
    return re.sub(r"\s+", " ", str(s)).strip().lower()


def _resolve_overview_sheet(xls):
    """Identificazione robusta del tab: match esatto normalizzato, poi fallback 'contains'."""
    norm = {name: _norm(name) for name in xls.sheet_names}
    for name, n in norm.items():
        if n == OVERVIEW_SHEET:
            return name
    for name, n in norm.items():
        if OVERVIEW_SHEET in n:
            return name
    raise ValueError(
        f"Nessun tab 'Overview' in {os.path.basename(str(xls.io))}; sheets={xls.sheet_names}"
    )


def _read_overview(path):
    with pd.ExcelFile(path, engine="openpyxl") as xls:
        sheet = _resolve_overview_sheet(xls)
        df = pd.read_excel(xls, sheet_name=sheet, dtype=str, keep_default_na=False)
    df.columns = [_norm(c) for c in df.columns]     # header normalizzato
    return df


def _workflow_from_filename(path):
    """Market = token dopo 'Search_Component_Page_Quality_' fino al primo spazio,
    con '_' -> '-'. Es: '...Quality_EN_IN - Audit Data ...' -> 'EN-IN'."""
    base = os.path.basename(path)
    m = re.search(re.escape(MARKET_PREFIX) + r"(\S+)", base)
    if not m:
        raise ValueError(f"Impossibile isolare il market dal filename: {base}")
    return m.group(1).replace("_", "-")


def _file_pattern(project_metadata):
    """Unica fonte di verita' per il glob: il file_pattern del livello smr-workflow nel DSL."""
    mc = (project_metadata.get("project_config", {}) or {}).get("module_config", {}) or {}
    lvl = (mc.get("aggregation_levels", {}) or {}).get("smr-workflow", {}) or {}
    return lvl.get("file_pattern", DEFAULT_FILE_PATTERN)


def _facebook_pass_rate(overview_df):
    for col in ("auditor_organization", "total_audits", "audits_passed"):
        if col not in overview_df.columns:
            raise ValueError(f"Colonna '{col}' assente nel tab Overview")
    fb = overview_df[overview_df["auditor_organization"].map(_norm) == AUDITOR_ORG_KEEP]
    if fb.empty:
        return None
    total = pd.to_numeric(fb["total_audits"], errors="coerce").sum()
    passed = pd.to_numeric(fb["audits_passed"], errors="coerce").sum()
    if not total or pd.isna(total):
        return None
    return {
        "total_audits": float(total),
        "audits_passed": float(passed),
        "pass_rate": float(passed) / float(total),
    }


def _generate_smr_workflow(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    target_goal = project_metadata.get("project_target")

    folder = pu.get_week_folder(
        pd.to_datetime(weekdatestr, errors="coerce"), project_id, RAWDATA_BASE_DIR
    )["path"]
    if not folder or not os.path.isdir(folder):
        return pd.DataFrame()

    pattern = _file_pattern(project_metadata)
    rows = []
    for path in sorted(glob.glob(os.path.join(folder, pattern))):
        try:
            stats = _facebook_pass_rate(_read_overview(path))
            workflow = _workflow_from_filename(path)
        except Exception as e:
            # Un file corrotto/lockato o mal-nominato non deve azzerare gli altri workflow.
            print(f"[WARN] {project_id}: skip file {os.path.basename(path)}: {e}")
            continue
        if stats is None:
            print(f"[WARN] {project_id}: nessuna riga facebook in {os.path.basename(path)}")
            continue
        rows.append({
            "week_ending": weekdatestr,
            "project_id": project_id,
            "workflow": workflow,
            "rater_count": 0,
            "auditor_count": 0,
            "job_instances": stats["total_audits"],
            "audited_instances": stats["total_audits"],
            "audited_instances_f1": 0,
            "target_goal": target_goal,
            "raters_above_target": pd.NA,
            "raters_above_target_f1": pd.NA,
            "workflow_score": stats["pass_rate"],
            "workflow_f1score": np.nan,
            "workflow_precision": np.nan,
            "workflow_recall": np.nan,
        })

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    # project_score = media dei workflow_score presenti in questo run (come AVG OVER(project) del SQL).
    df["project_score"] = df["workflow_score"].mean()
    df["project_f1score"] = np.nan
    df["project_precision"] = np.nan
    df["project_recall"] = np.nan
    return df


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "smr-workflow":
        return _generate_smr_workflow(weekdatestr, project_metadata)
    raise ValueError(
        f"Livello AGGREGATE non supportato '{level}' per {project_metadata.get('project_id')}"
    )
