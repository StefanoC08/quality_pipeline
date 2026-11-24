"""PREAGGREGATED reshape per WG Search Measurement - Page Quality Eval (a01TR00000hKP4qYAGn1).
(Legacy DSL name for this module: "AGGREGATE" - still what this project's masterfile
_project_config actually says; canonicalised to "PREAGGREGATED" at dispatch time in
transform_rawdata.process_item(), so the module contract below is unaffected.)

Dati audit gia' pre-aggregati dal client, nessun grano per-job/per-rater nel senso "eval
parquet" del resto della pipeline - ma il tab "qa_report" ha comunque una riga per audit
con annotator_id/auditor_id, quindi un grano contributor esiste ed e' sfruttabile. Ogni
reporting week vengono consegnati 3 workbook Excel (uno per workflow/market) nella cartella
"WE yyyy.mm.dd", ciascuno con (tra gli altri) due tab rilevanti:

  - "<market>_..._qa_report" (fine tab name, es. 'EN_IN_PQ_Prod_qa_report'): una riga per
    audit, colonne annotator_id, auditor_id, auditor_organization, instance_id, QA_score,
    audit_status ('Audit Approved' / 'Audit Rejected'), original_submission_time, ...
  - "Overview": pre-aggregato, una riga per (auditor_organization, batch_name):
    auditor_organization | queue | batch_name | total_audits | audits_passed | ...

Regola di business (fornita dal provider dati, uguale per entrambi i tab):
  - tenere solo auditor_organization == "facebook"

Le due tab producono due livelli della QL ladder (non piu' un solo `smr-workflow`):
  - "contributor": dal tab qa_report, una riga per (file/market, annotator_id) - il grano
    piu' fine disponibile in questa sorgente.
  - "objective": dal tab Overview, una riga per file/market (il tab e' gia' aggregato al
    livello auditor_organization/batch, quindi le colonne core score/jobs_* vengono da
    li'). Le tre colonne rater-derived (raters_above_target/raters_evaluated/
    pct_raters_above_target) NON vengono pero' dall'Overview, che non ha grano
    contributor: sono calcolate dal tab qa_report dello STESSO workbook, con lo stesso
    filtro facebook e lo stesso raggruppamento per annotator_id usato per "contributor"
    (helper condiviso `_rater_grouped_stats`) - cosi' il cascade dell'engine verso
    ql-workflow (SUM per-objective, vedi preaggregated_engine._rollup) le propaga invece
    di sommare NA per ogni riga objective. Se per quel file il tab qa_report manca, non e'
    leggibile, o gli manca una colonna richiesta, le tre colonne restano NA con un [WARN]
    (mai 0: uno zero sarebbe indistinguibile da "nessun rater sopra target") - la riga
    Overview resta comunque valida per le altre colonne.

Consistenza tra i due tab, verificata sul dato reale (EN_IN, WE 2026.07.31): 289 righe
facebook nel qa_report (280 'Audit Approved', 9 'Audit Rejected', 20 annotator_id distinti)
== la riga facebook di Overview (total_audits=289, audits_passed=280) - lo stesso universo
di audit che rende raters_evaluated (dal qa_report) e jobs_total/jobs_correct
(dall'Overview) confrontabili sulla stessa riga objective.

Il market NON e' presente come colonna nei dati - va ricavato dal nome file: il token tra
il prefisso fisso "Search_Component_Page_Quality_" e il primo spazio, con '_' sostituito
da '-' (es. "...Quality_EN_IN - Audit Data 07_17_2026 - 07_24_2026.xlsx" -> "EN-IN").
Dal 2026-11 (Mercury deprecato) il grano objective e' keyed per MARKET: il market del
filename E' la chiave, senza alcuna risoluzione. project_objective_id/name sono solo
INFORMATIVI: il PO delle righe roster Falcon dei rater in quel market
(market_resolution.roster_objective), se univoco; altrimenti 'UNMAPPED'. Il target e'
quello del market (market_resolution.lookup_market_targets: Falcon -> DSL
objective_targets -> backup Mercury), con fallback al project_target del masterfile.

Poiche' preaggregated_engine (ex aggregate_engine) concatena tutti i file di un livello in
un unico DataFrame perdendo il filename, questo modulo ri-globba da se' la cartella
settimana (stesso file_pattern dichiarato nel DSL sotto la chiave legacy
module_config.aggregation_levels - questo progetto non e' ancora stato rinominato alla
chiave corrente source_grains, ma funziona identico via il fallback che
preaggregated_engine applica in lettura -, con fallback a DEFAULT_FILE_PATTERN quando il
livello richiesto non ha una entry propria) per attribuire una riga per file - stesso
approccio di _load_pattern in mod_a01Hs00001q1a2VIAQ.py. Il `combined_df` passato
dall'engine e' ignorato di proposito: serve solo all'engine come gate "esiste almeno un
file questa settimana".
"""

import glob
import os
import re

import pandas as pd

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.lookups import market_resolution

RAWDATA_BASE_DIR = cfg.RAWDATA_ROOT_PATH

AUDITOR_ORG_KEEP = "facebook"
QA_REPORT_SHEET_SUFFIX = "_qa_report"           # match case/space-insensitive, suffix first
OVERVIEW_SHEET = "overview"                     # match case/space-insensitive
MARKET_PREFIX = "Search_Component_Page_Quality_"
DEFAULT_FILE_PATTERN = "*Audit Data*.xlsx"

# Exact output column order for each QL level (contract with the QL ladder / downstream
# consumers - reindexed onto every produced frame regardless of source column order).
# Must match pipeline_lib/sql/levels/level_contributor.sql and level_objective.sql
# column-for-column (the named metric panel: score, accuracy, precision, recall, f1,
# exact_agreement, relative_agreement - score_label/score_job dropped, project_name/
# segment_name are NOT listed here, they are injected centrally by ql_sync.write_ql_table).
CONTRIBUTOR_COLUMNS = [
    "mercury_project_id", "segment", "pipeline_project_id", "reporting_week", "rater_id",
    "project_objective_id", "project_objective_name", "market", "market_overridden",
    "jobs_distinct", "auditors_distinct", "audit_queues_distinct", "rating_queues_distinct",
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
    "weight_total", "weight_correct", "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
    "project_objective_target", "is_above_target",
    "pipeline_base", "pipeline_metric",
]

OBJECTIVE_COLUMNS = [
    "mercury_project_id", "segment", "pipeline_project_id", "reporting_week",
    "project_objective_id", "project_objective_name", "market", "market_overridden",
    "contributors_active", "jobs_distinct", "auditors_distinct", "audit_queues_distinct",
    "rating_queues_distinct",
    "labels_total", "labels_correct", "tp", "fp", "tn", "fn", "labels_exact", "labels_relative",
    "weight_total", "weight_correct", "jobs_total", "jobs_correct",
    "score", "accuracy", "precision", "recall", "f1", "exact_agreement", "relative_agreement",
    "project_objective_target", "raters_above_target", "raters_evaluated",
    "pct_raters_above_target",
    "pipeline_base", "pipeline_metric",
]


def _norm(s):
    """Normalizza per confronti robusti: collassa gli spazi, strip, lowercase."""
    return re.sub(r"\s+", " ", str(s)).strip().lower()


def _resolve_sheet(xls, exact_name=None, suffix=None, contains=None, label="tab"):
    """Identificazione robusta di un tab: match esatto normalizzato, poi suffix, poi
    'contains', tutti sul nome normalizzato."""
    norm = {name: _norm(name) for name in xls.sheet_names}
    if exact_name:
        for name, n in norm.items():
            if n == exact_name:
                return name
    if suffix:
        for name, n in norm.items():
            if n.endswith(suffix):
                return name
    if contains:
        for name, n in norm.items():
            if contains in n:
                return name
    raise ValueError(
        f"Nessun tab '{label}' in {os.path.basename(str(xls.io))}; sheets={xls.sheet_names}"
    )


def _resolve_overview_sheet(xls):
    return _resolve_sheet(xls, exact_name=OVERVIEW_SHEET, contains=OVERVIEW_SHEET, label="Overview")


def _resolve_qa_report_sheet(xls):
    return _resolve_sheet(
        xls, suffix=QA_REPORT_SHEET_SUFFIX, contains="qa_report", label="qa_report"
    )


def _read_sheet(path, resolver):
    with pd.ExcelFile(path, engine="openpyxl") as xls:
        sheet = resolver(xls)
        df = pd.read_excel(xls, sheet_name=sheet, dtype=str, keep_default_na=False)
    df.columns = [_norm(c) for c in df.columns]     # header normalizzato
    return df


def _read_overview(path):
    return _read_sheet(path, _resolve_overview_sheet)


def _read_qa_report(path):
    return _read_sheet(path, _resolve_qa_report_sheet)


def _workflow_from_filename(path):
    """Market = token dopo 'Search_Component_Page_Quality_' fino al primo spazio,
    con '_' -> '-'. Es: '...Quality_EN_IN - Audit Data ...' -> 'EN-IN'."""
    base = os.path.basename(path)
    m = re.search(re.escape(MARKET_PREFIX) + r"(\S+)", base)
    if not m:
        raise ValueError(f"Impossibile isolare il market dal filename: {base}")
    return m.group(1).replace("_", "-")


def _file_pattern(project_metadata, level):
    """Unica fonte di verita' per il glob: il file_pattern del livello richiesto nel DSL,
    con fallback al pattern di default quando il livello non ha una entry propria in
    module_config.aggregation_levels (chiave legacy usata da questo progetto - source_grains
    e' il nome corrente della stessa chiave nella DSL; preaggregated_engine accetta entrambe,
    quindi qui non e' necessario cambiarla)."""
    mc = (project_metadata.get("project_config", {}) or {}).get("module_config", {}) or {}
    lvl = (mc.get("aggregation_levels", {}) or {}).get(level, {}) or {}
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


def _iter_market_files(weekdatestr, project_metadata, level):
    """Yields (path, market) for every source file this week, market already resolved
    from the filename. Corrupted/lockato/mal-nominato files are skipped with a [WARN]
    print rather than failing the whole level."""
    project_id = project_metadata["project_id"]
    folder = pu.get_week_folder(
        pd.to_datetime(weekdatestr, errors="coerce"), project_id, RAWDATA_BASE_DIR
    )["path"]
    if not folder or not os.path.isdir(folder):
        return

    pattern = _file_pattern(project_metadata, level)
    for path in sorted(glob.glob(os.path.join(folder, pattern))):
        try:
            market = _workflow_from_filename(path)
        except Exception as e:
            print(f"[WARN] {project_id}: skip file {os.path.basename(path)}: {e}")
            continue
        yield path, market


def _informational_po(project_id, rater_ids, market):
    """INFORMATIONAL (project_objective_id, project_objective_name) for `rater_ids` in
    `market`: the single PO of their Falcon roster rows in that market
    (market_resolution.roster_objective), 'UNMAPPED' for both when none or several. A PO
    seen under more than one name (renamed in Mercury) keeps its id with name NA.
    Never a key - the objective grain is keyed by market (2026-11)."""
    resolver = market_resolution.get_resolver(project_id)
    key = market_resolution.norm_market(market)
    names = {}
    for r in rater_ids:
        po_id, po_name = resolver.roster_objective(str(r), key)
        if po_id:
            names.setdefault(po_id, set()).add(po_name)
    if len(names) != 1:
        return market_resolution.UNMAPPED, market_resolution.UNMAPPED
    po_id, po_names = next(iter(names.items()))
    po_names.discard(None)
    return po_id, next(iter(po_names)) if len(po_names) == 1 else pd.NA


def _resolve_target(project_id, market, project_metadata, weekdatestr=None):
    """Market target (0-1) via market_resolution.lookup_market_targets (Falcon -> DSL
    objective_targets -> Mercury backup), as of the reporting week, falling back to the
    masterfile's project_target, else NA."""
    targets, _sources = market_resolution.lookup_market_targets(
        [project_id], (project_metadata.get("project_config") or {}).get("objective_targets"),
        markets=[market],
        as_of=pd.to_datetime(weekdatestr, errors="coerce") if weekdatestr else None)
    target = targets.get(market_resolution.norm_market(market))
    if target is None:
        target = project_metadata.get("project_target")
    return target if target is not None else pd.NA


def _identity_columns(weekdatestr, project_metadata):
    return {
        "mercury_project_id": project_metadata["mercury_project_id"],
        "segment": str(project_metadata["pipeline_segment"]),
        "pipeline_project_id": project_metadata["project_id"],
        "reporting_week": weekdatestr,
        "pipeline_base": project_metadata.get("project_base"),
        "pipeline_metric": project_metadata.get("project_metric"),
    }


def _rater_grouped_stats(path, project_id, target):
    """Contributor grain shared by `_generate_contributor` and `_generate_objective`:
    reads the qa_report tab for `path`, keeps facebook rows, groups by annotator_id and
    returns one dict per rater (annotator_id, jobs_distinct, auditors_distinct,
    jobs_total, jobs_correct, score, is_above_target) evaluated against `target`.

    Returns None (after printing a [WARN]) if the qa_report tab is missing, unreadable,
    or lacks a required column - the caller decides what that means for its own level
    (skip the file entirely for contributor; fall back to NA for objective's rater-derived
    columns while keeping the rest of the Overview-derived row).
    """
    try:
        qa = _read_qa_report(path)
    except Exception as e:
        print(f"[WARN] {project_id}: skip file {os.path.basename(path)}: {e}")
        return None

    for col in ("annotator_id", "auditor_id", "audit_status", "instance_id"):
        if col not in qa.columns:
            print(f"[WARN] {project_id}: colonna '{col}' assente in {os.path.basename(path)} - skip file")
            return None

    fb = qa[qa["auditor_organization"].map(_norm) == AUDITOR_ORG_KEEP] if "auditor_organization" in qa.columns else qa.iloc[0:0]

    has_target = target is not None and target is not pd.NA
    rows = []
    for annotator_id, grp in fb.groupby("annotator_id", dropna=False):
        jobs_total = len(grp)
        jobs_correct = int((grp["audit_status"].map(_norm) == "audit approved").sum())
        score = (jobs_correct / jobs_total) if jobs_total else None
        is_above_target = (score >= target) if (score is not None and has_target) else pd.NA
        rows.append({
            "annotator_id": annotator_id,
            "jobs_distinct": grp["instance_id"].nunique(),
            "auditors_distinct": grp["auditor_id"].nunique(),
            "jobs_total": jobs_total,
            "jobs_correct": jobs_correct,
            "score": score,
            "is_above_target": is_above_target,
        })
    return rows


def _raters_above_from_rows(rater_rows):
    """Mirrors preaggregated_engine._rollup's `_raters_above` aggregation: NA when every
    rater's is_above_target is NA (including the empty-list case), else the count of
    raters strictly resolved True (NA treated as not-above, same as the engine's
    `s.dropna().astype(bool).sum()`)."""
    vals = [r["is_above_target"] for r in rater_rows]
    if not vals or all(pd.isna(v) for v in vals):
        return pd.NA
    return int(sum(1 for v in vals if pd.notna(v) and bool(v)))


def _generate_contributor(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    rows = []
    for path, market in _iter_market_files(weekdatestr, project_metadata, "contributor"):
        target = _resolve_target(project_id, market, project_metadata, weekdatestr)

        rater_rows = _rater_grouped_stats(path, project_id, target)
        if rater_rows is None:
            continue

        for r in rater_rows:
            obj_id, obj_name = _informational_po(project_id, [r["annotator_id"]], market)
            row = dict(identity)
            row.update({
                "rater_id": str(r["annotator_id"]),
                "project_objective_id": obj_id,
                "project_objective_name": obj_name,
                "market": market,
                "market_overridden": False,
                "jobs_distinct": r["jobs_distinct"],
                "auditors_distinct": r["auditors_distinct"],
                "audit_queues_distinct": pd.NA,
                "rating_queues_distinct": pd.NA,
                # One audit == one job with a single pass/fail outcome == one label
                # (2026-09): labels_* mirror jobs_* so labels_correct/labels_total is the
                # same pass rate as score/accuracy. No finer per-label data exists here.
                "labels_total": r["jobs_total"],
                "labels_correct": r["jobs_correct"],
                "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
                "labels_exact": pd.NA,
                "labels_relative": pd.NA,
                "weight_total": pd.NA,
                "weight_correct": pd.NA,
                "jobs_total": r["jobs_total"],
                "jobs_correct": r["jobs_correct"],
                # score/accuracy: this source has only job-grain pass/fail data (no
                # labels_exact/tp/fp/fn), so score == accuracy == the job pass rate
                # regardless of pipeline_metric - verified against the masterfile:
                # this project's _project_metric is "Accuracy", which is exactly the
                # level_contributor.sql CASE's ELSE (accuracy) branch for base='audit'.
                # precision/recall/f1/exact_agreement/relative_agreement are simply not
                # computable from this source (NA, not 0 - "not computed" != "zero").
                "score": r["score"],
                "accuracy": r["score"],
                "precision": pd.NA,
                "recall": pd.NA,
                "f1": pd.NA,
                "exact_agreement": pd.NA,
                "relative_agreement": pd.NA,
                "project_objective_target": target,
                "is_above_target": r["is_above_target"],
            })
            rows.append(row)

    if not rows:
        return pd.DataFrame(columns=CONTRIBUTOR_COLUMNS)

    df = pd.DataFrame(rows)
    return df.reindex(columns=CONTRIBUTOR_COLUMNS)


def _generate_objective(weekdatestr, project_metadata):
    project_id = project_metadata["project_id"]
    identity = _identity_columns(weekdatestr, project_metadata)

    rows = []
    for path, market in _iter_market_files(weekdatestr, project_metadata, "objective"):
        try:
            overview = _read_overview(path)
            stats = _facebook_pass_rate(overview)
        except Exception as e:
            print(f"[WARN] {project_id}: skip file {os.path.basename(path)}: {e}")
            continue
        if stats is None:
            print(f"[WARN] {project_id}: nessuna riga facebook in {os.path.basename(path)}")
            continue

        target = _resolve_target(project_id, market, project_metadata, weekdatestr)
        score = stats["pass_rate"]

        # raters_above_target/raters_evaluated/pct_raters_above_target: no contributor
        # grain in Overview, so these come from the qa_report tab of this SAME workbook
        # (same facebook filter + annotator_id grouping as _generate_contributor, via the
        # shared _rater_grouped_stats helper) - not from Overview. raters_evaluated is the
        # rater headcount regardless of target resolution (mirrors level_objective.sql's
        # COUNT(DISTINCT rater_id) / preaggregated_engine._rollup's grouped.size()); NA
        # propagates only into raters_above_target/pct when the target itself doesn't
        # resolve (is_above_target is NA for every rater in that case, since target is
        # uniform across all raters of a given file/market).
        rater_rows = _rater_grouped_stats(path, project_id, target)
        if rater_rows is None:
            print(
                f"[WARN] {project_id}: raters_above_target/raters_evaluated/"
                f"pct_raters_above_target NA per {os.path.basename(path)} "
                "(qa_report non disponibile o colonna richiesta mancante)"
            )
            raters_above_target = pd.NA
            raters_evaluated = pd.NA
            pct_raters_above_target = pd.NA
        else:
            raters_evaluated = len(rater_rows)
            raters_above_target = _raters_above_from_rows(rater_rows)
            pct_raters_above_target = (
                float(raters_above_target) / raters_evaluated
                if pd.notna(raters_above_target) and raters_evaluated
                else pd.NA
            )
        # Informational PO of the market row: the single roster PO of this file's
        # raters, else UNMAPPED (also when qa_report is unavailable).
        obj_id, obj_name = _informational_po(
            project_id, [r["annotator_id"] for r in (rater_rows or [])], market)

        row = dict(identity)
        row.update({
            "project_objective_id": obj_id,
            "project_objective_name": obj_name,
            "market": market,
            "market_overridden": False,
            "contributors_active": pd.NA,
            "jobs_distinct": pd.NA,
            "auditors_distinct": pd.NA,
            "audit_queues_distinct": pd.NA,
            "rating_queues_distinct": pd.NA,
            # One audit == one label - see _generate_contributor (2026-09).
            "labels_total": stats["total_audits"],
            "labels_correct": stats["audits_passed"],
            "tp": pd.NA, "fp": pd.NA, "tn": pd.NA, "fn": pd.NA,
            "labels_exact": pd.NA,
            "labels_relative": pd.NA,
            "weight_total": pd.NA,
            "weight_correct": pd.NA,
            "jobs_total": stats["total_audits"],
            "jobs_correct": stats["audits_passed"],
            # score/accuracy: see _generate_contributor - same job-grain-only source,
            # same "metric is Accuracy" verification.
            "score": score,
            "accuracy": score,
            "precision": pd.NA,
            "recall": pd.NA,
            "f1": pd.NA,
            "exact_agreement": pd.NA,
            "relative_agreement": pd.NA,
            "project_objective_target": target,
            # See the comment above where these three are computed - sourced from
            # qa_report's contributor grain, not from Overview. NA-not-zero is a hard
            # design rule (a 0 would read as "no rater above target" rather than "not
            # computable"), preserved both when the target doesn't resolve and when
            # qa_report itself is unavailable for this file.
            "raters_above_target": raters_above_target,
            "raters_evaluated": raters_evaluated,
            "pct_raters_above_target": pct_raters_above_target,
        })
        rows.append(row)

    if not rows:
        return pd.DataFrame(columns=OBJECTIVE_COLUMNS)

    df = pd.DataFrame(rows)
    return df.reindex(columns=OBJECTIVE_COLUMNS)


def generate_report(level, combined_df, weekdatestr, project_metadata):
    if level == "contributor":
        return _generate_contributor(weekdatestr, project_metadata)
    if level == "objective":
        return _generate_objective(weekdatestr, project_metadata)
    raise ValueError(
        f"Livello AGGREGATE non supportato '{level}' per {project_metadata.get('project_id')}"
    )
