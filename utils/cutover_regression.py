"""Mercury -> Falcon cutover regression: re-run transform + QL for recent weeks into an
ISOLATED pipeline root and compare the QL CSVs with production.

Nothing is written to the production tree or next to the raw files: PIPELINE_ROOT_PATH is
pointed at --root (a copy of the masterfile + Pipeline_State/cache is made there), and the
items are processed with transform_rawdata.process_file / preaggregated_engine directly
(process_item would write ingestion reports next to the raw files).

    python utils/cutover_regression.py --since 2026-11-06            # prepare root, run, compare
    python utils/cutover_regression.py --since 2026-11-06 --compare-only

Output: <root>/regression_report/{levels.csv, contributor_market_changes.csv, items.csv}.
"""
import argparse
import json
import os
import shutil
import sys
import traceback
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
PROD_ROOT = Path(os.getenv("PROD_PIPELINE_ROOT_PATH", "c:/quality_pipeline"))
COUNTERS = ("labels_total", "labels_correct", "jobs_total", "jobs_correct", "weight_total", "tp", "fp", "fn")


def prepare_root(root: Path) -> None:
    (root / "Pipeline_State" / "cache").mkdir(parents=True, exist_ok=True)
    for sub in ("queues", "logs"):
        (root / "Pipeline_State" / sub).mkdir(parents=True, exist_ok=True)
    shutil.copy2(PROD_ROOT / "project_master_list.xlsx", root / "project_master_list.xlsx")
    for f in (PROD_ROOT / "Pipeline_State" / "cache").iterdir():
        if f.is_file():
            shutil.copy2(f, root / "Pipeline_State" / "cache" / f.name)


def run(root: Path, since: str, include_deprecated: bool = False) -> list:
    import pandas as pd
    import pipeline_lib.config as cfg
    import pipeline_lib.pipeline_utils as pu
    from pipeline_lib.lookups import market_resolution
    import pipeline_lib.transform_rawdata as tr
    import pipeline_lib.ql_sync as qs
    from pipeline_lib.preaggregated_engine import process_preaggregated_item

    from pipeline_lib.lookups import objective_cache

    assert Path(cfg.PIPELINE_ROOT_PATH).resolve() == root.resolve(), "not running on the regression root"
    if include_deprecated:
        # Reprocess weeks of segments deprecated since (their masterfile row, DSL included,
        # is kept as-is): swap the module-level lists both stages read metadata from.
        full = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False, include_deprecated=True)
        tr.project_list_df = full
        qs.project_list_df = full
        print("including Deprecated masterfile rows:", int((full["project_status"] == "Deprecated").sum()))
    print("market cache:", market_resolution.ensure_local_cache(), market_resolution.cache_refreshed_at())
    print("objective cache (static, project names):", objective_cache.ensure_local_cache())
    q = pd.read_csv(PROD_ROOT / "Pipeline_State" / "queues" / "transformation_queue.csv", dtype=str)
    # data_week mixes formats in the queue CSV ('2026-11-06', '6/12/2026'): compare as dates.
    q["_wk"] = pd.to_datetime(q["data_week"], format="mixed", errors="coerce")
    q = q[(q["_wk"] >= pd.Timestamp(since)) & (q["transform_status"] == "transformed")]
    q["data_week"] = q["_wk"].dt.strftime("%Y-%m-%d")
    q = q.sort_values("item_id", key=lambda s: s.astype(int)).drop_duplicates(["project_id", "data_week", "filename"], keep="last")
    results, ql_todo, preagg_done = [], set(), set()
    for item in q.to_dict("records"):
        pid, week = item["project_id"], item["data_week"]
        md = pu.get_project_metadata(pid, tr.project_list_df)
        if not md:
            results.append({"project_id": pid, "week": week, "file": item["filename"], "result": "no_metadata"})
            continue
        module = (md.get("project_config") or {}).get("module")
        try:
            if module in ("PREAGGREGATED", "AGGREGATE"):
                if (pid, week) in preagg_done:
                    continue
                preagg_done.add((pid, week))
                ok, info = process_preaggregated_item(item, md)
            else:
                raw = os.path.join(pu.get_week_folder(pd.to_datetime(week), pid, cfg.RAWDATA_ROOT_PATH)["path"], item["filename"])
                ok, info = tr.process_file(raw, md, week)
                if ok:
                    ql_todo.add((pid, week))
            etl = ((info or {}).get("transform_info") or {}).get("etl") or {}
            results.append({"project_id": pid, "week": week, "file": item["filename"], "module": module,
                            "result": "ok" if ok else "failed",
                            "error": ((info or {}).get("transform_info") or {}).get("transform_error"),
                            "rules": json.dumps({k: v for k, v in etl.items()
                                                 if k.startswith(("market_rule_", "objective_rule_"))})})
        except Exception as e:  # keep going, report it
            traceback.print_exc()
            results.append({"project_id": pid, "week": week, "file": item["filename"], "module": module,
                            "result": "exception", "error": f"{type(e).__name__}: {e}"})
    for pid, week in sorted(ql_todo):
        try:
            marker = qs.process_ql_item(pid, week)
            results.append({"project_id": pid, "week": week, "file": "<ql>", "result": marker})
        except Exception as e:
            traceback.print_exc()
            results.append({"project_id": pid, "week": week, "file": "<ql>", "result": "exception",
                            "error": f"{type(e).__name__}: {e}"})
    return results


def compare(root: Path, since: str, results: list) -> None:
    import pandas as pd
    out = root / "regression_report"
    out.mkdir(exist_ok=True)
    if results:
        pd.DataFrame(results).to_csv(out / "items.csv", index=False)
    rows, changes = [], []
    test_csv = root / "Data_Tables" / "csv"
    for f in sorted(test_csv.glob("*/*/*.csv")):
        owner, week = f.parent.parent.name, f.parent.name
        if week < since:
            continue
        prod = PROD_ROOT / "Data_Tables" / "csv" / owner / week / f.name
        t = pd.read_csv(f, dtype=str)
        rec = {"owner": owner, "week": week, "file": f.name, "rows_test": len(t)}
        if not prod.exists():
            rec["status"] = "new_file"
            rows.append(rec)
            continue
        p = pd.read_csv(prod, dtype=str)
        rec["rows_prod"] = len(p)
        rec["columns_identical"] = list(p.columns) == list(t.columns)
        if not rec["columns_identical"]:
            rec["col_diff"] = f"-{sorted(set(p.columns) - set(t.columns))} +{sorted(set(t.columns) - set(p.columns))}"
        for c in COUNTERS:
            if c in p.columns and c in t.columns:
                a = pd.to_numeric(p[c], errors="coerce").sum()
                b = pd.to_numeric(t[c], errors="coerce").sum()
                rec[f"{c}_equal"] = bool(abs(a - b) < 1e-6)
        if "market" in p.columns:
            rec["markets_prod"] = "|".join(sorted(p["market"].dropna().unique()))[:200]
            rec["markets_test"] = "|".join(sorted(t["market"].dropna().unique()))[:200]
        if "target" in "|".join(p.columns) and "project_objective_target" in t.columns:
            rec["target_null_prod"] = int(p.get("project_objective_target", pd.Series(dtype=str)).isna().sum())
            rec["target_null_test"] = int(t["project_objective_target"].isna().sum())
        if f.name.endswith("_ql-contributor.csv") and {"rater_id", "market"} <= set(p.columns) & set(t.columns):
            m = p[["rater_id", "market"]].merge(t[["rater_id", "market"]], on="rater_id", how="outer",
                                                suffixes=("_prod", "_test"))
            m = m[m["market_prod"].fillna("") != m["market_test"].fillna("")]
            for r in m.itertuples(index=False):
                changes.append({"owner": owner, "week": week, "rater_id": r.rater_id,
                                "market_prod": r.market_prod, "market_test": r.market_test})
        rows.append(rec)
    lv = pd.DataFrame(rows)
    lv.to_csv(out / "levels.csv", index=False)
    pd.DataFrame(changes).to_csv(out / "contributor_market_changes.csv", index=False)
    print(f"\n{len(lv)} QL files compared -> {out}")
    if not lv.empty:
        print("columns identical:", lv.get("columns_identical", pd.Series(dtype=bool)).value_counts(dropna=False).to_dict())
        for c in COUNTERS:
            k = f"{c}_equal"
            if k in lv:
                print(f"{k}:", lv[k].value_counts(dropna=False).to_dict())
    print("contributor market changes:", len(changes))
    if results:
        print(pd.DataFrame(results).groupby("result").size().to_dict())


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since", required=True, help="first reporting week (YYYY-MM-DD)")
    ap.add_argument("--root", default=str(REPO / ".cache" / "cutover_regression" / "root"))
    ap.add_argument("--compare-only", action="store_true")
    ap.add_argument("--include-deprecated", action="store_true",
                    help="also reprocess segments whose masterfile row is Deprecated")
    args = ap.parse_args()
    root = Path(args.root)
    if not args.compare_only:
        if root.exists():
            shutil.rmtree(root)
        prepare_root(root)
    # Must be set before any pipeline_lib import (config reads them at import time).
    os.environ["PIPELINE_ROOT_PATH"] = str(root)
    os.environ.pop("PIPELINE_STATE_PATH", None)
    os.environ["FALCON_CACHE_DIR"] = str(root / ".local_falcon")
    os.environ["CACHE_DB_PATH"] = str(root / ".local_objective_cache.sqlite")
    sys.path.insert(0, str(REPO))
    results = [] if args.compare_only else run(root, args.since, args.include_deprecated)
    compare(root, args.since, results)


if __name__ == "__main__":
    main()
