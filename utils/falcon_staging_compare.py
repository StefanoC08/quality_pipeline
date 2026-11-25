"""STAGING - compare the Falcon market resolution with the one production froze.

Reads the already-written eval parquet (read-only), takes every distinct
(project, week, rater, rating queue) with its row count and the `market` production
froze at transform time (Mercury objective -> market, or the workflow_map roster
override), resolves the same key with the staged Falcon procedure
(pipeline_lib/lookups/falcon_staging.py) and writes a comparison under
.cache/falcon_staging/compare_<timestamp>/ (never on the SharePoint tree):

  summary_by_project.csv   rows / coverage / agreement per project (row-weighted)
  rules_by_project.csv     how many rows each Falcon waterfall rule decided
  disagreements.csv        both mapped, different market - with the evidence
                           (roster markets, active roster markets, queue markets)
  falcon_unmapped.csv      production mapped it, Falcon did not
  falcon_only.csv          Falcon mapped it, production had UNMAPPED
  project_identity.csv     what each mapped project matched in Falcon (roster SRTs,
                           max-bill ids, queues, markets, max-bills missing from markets_db)

By default only the latest 2 eval weeks are compared (the roster is a current
snapshot: older weeks mostly measure roster drift, not the procedure).

    python utils/falcon_staging_compare.py --refresh              # pull Falcon via Mode, last 2 weeks
    python utils/falcon_staging_compare.py --weeks 1              # only the latest eval week
    python utils/falcon_staging_compare.py --since 2026-10-01     # explicit start (overrides --weeks)
    python utils/falcon_staging_compare.py --project a01TR00000fzBLhYAM-0 --project ...
    python utils/falcon_staging_compare.py --market-signal \
        "a01Hs00001ocUabIAE-0={\"column\": \"source.market\", \"mode\": \"source\"}"

Market signal (DSL `market_signal`, pipeline_lib/market_signal.py): for a project that
declares it - in its masterfile DSL, or via --market-signal (staging override, wins over
the DSL) - the per-row signal is not in the eval parquet, so its keys are rebuilt from the
RAW files of the same weeks by running the project's real transformer in memory (dispatcher
+ module, nothing written); the frozen production market is joined back from the eval on
(week, rater). Small row-count differences vs the eval are expected (the rater exclusion
file and min_instances_per_job run in process_file, not here).

Nothing here writes to the eval/QL tables or the production cache.
"""
import argparse
import glob
import os
import sys
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import duckdb
import pandas as pd

import json
import re

import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib import market_signal as ms
from pipeline_lib.lookups import falcon_staging as fs
from pipeline_lib.project_transformers.dispatcher import load_source_dataframe, process_dataframe

_SKIP_FILE = re.compile(r"(_report_\d+\.txt$|_(?:po|market)-resolution_\d+\.jsonl$|^_?exclusion[^.]*\.(csv|xlsx)$)", re.I)


def load_eval_keys(projects, since, weeks) -> pd.DataFrame:
    files = glob.glob(os.path.join(cfg.EVAL_PARQUET_DIR_PATH, "*", "*", "*_ql-eval.parquet"))
    if not since:
        # latest N week folders across the (filtered) eval tree
        all_weeks = sorted({Path(f).parent.name for f in files
                            if not projects or Path(f).parent.parent.name in projects})
        since = all_weeks[-weeks] if len(all_weeks) >= weeks else (all_weeks[0] if all_weeks else None)
        print(f"comparing the latest {weeks} eval week(s): >= {since}")
    keep = []
    for f in files:
        owner, week = Path(f).parent.parent.name, Path(f).parent.name
        if projects and owner not in projects:
            continue
        if since and week < since:
            continue
        keep.append(f)
    if not keep:
        raise SystemExit("no eval parquet matches the filters")
    print(f"reading {len(keep)} eval parquet file(s)...")
    con = duckdb.connect()
    # union_by_name does not add a column no file has: probe the queue id column.
    cols = {r[0] for r in con.execute(
        f"DESCRIBE SELECT * FROM read_parquet({keep!r}, union_by_name=true)").fetchall()}
    qid = "CAST(rating_queue_id AS VARCHAR)" if "rating_queue_id" in cols else "NULL"
    qname = "CAST(rating_queue_name AS VARCHAR)" if "rating_queue_name" in cols else "NULL"
    # The week is the parent folder of the file (<owner>/<week>/<file>); paths can mix
    # '/' and (escaped) '\' separators on Windows.
    return con.execute(rf"""
        SELECT
            pipeline_project_id,
            regexp_extract(filename, '(\d{{4}}-\d{{2}}-\d{{2}})[\\/]+[^\\/]+$', 1) AS week,
            CAST(rater_id AS VARCHAR)            AS rater_id,
            {qid}                                AS rating_queue_id,
            {qname}                              AS rating_queue_name,
            CAST(market AS VARCHAR)              AS current_market,
            CAST(project_objective_name AS VARCHAR) AS current_objective_name,
            count(*)                             AS rows
        FROM read_parquet({keep!r}, union_by_name=true, filename=true)
        GROUP BY ALL
    """).df()


def _raw_week(folder_name: str) -> str | None:
    m = re.search(r"(\d{4})[.\-](\d{2})[.\-](\d{2})", folder_name)
    return f"{m.group(1)}-{m.group(2)}-{m.group(3)}" if m else None


def load_signal_keys(pid: str, metadata: dict, spec: ms.MarketSignalSpec, weeks: list,
                     eval_keys: pd.DataFrame) -> pd.DataFrame:
    """Keys of one market_signal project rebuilt from its raw files (real transformer, in memory)."""
    folders = glob.glob(os.path.join(cfg.RAWDATA_ROOT_PATH, f"{pid}_*"))
    if not folders:
        raise SystemExit(f"{pid}: raw folder not found under {cfg.RAWDATA_ROOT_PATH}")
    pattern = re.compile(pu.extract_file_pattern(metadata["project_config"].get("files_filter", {})) or ".*")
    parts = []
    for wdir in sorted(glob.glob(os.path.join(folders[0], "*"))):
        week = _raw_week(os.path.basename(wdir))
        if week not in weeks:
            continue
        for f in sorted(os.listdir(wdir)):
            if _SKIP_FILE.search(f) or not pattern.match(f):
                continue
            md = json.loads(json.dumps(metadata, default=str))
            md["project_config"][ms.KEY] = {"column": spec.column, "mode": spec.mode, "aliases": spec.aliases}
            mc = md["project_config"].setdefault("module_config", {})
            mc["reporting_week"], mc["raw_file_path"] = week, os.path.join(wdir, f)
            df = load_source_dataframe(os.path.join(wdir, f), md)
            out, _ = process_dataframe(df, md)
            if out is None or out.empty:
                continue
            for c in ("rating_queue_id", "rating_queue_name", ms.COLUMN):
                if c not in out.columns:
                    out[c] = pd.NA
            g = (out.assign(rater_id=out["rater_id"].astype("string"))
                    .groupby(["rater_id", "rating_queue_id", "rating_queue_name", ms.COLUMN], dropna=False)
                    .size().rename("rows").reset_index())
            g.insert(0, "week", week)
            parts.append(g)
            print(f"  {pid} {week} {f}: {len(out)} rows")
    if not parts:
        return pd.DataFrame()
    keys = pd.concat(parts, ignore_index=True)
    keys.insert(0, "pipeline_project_id", pid)
    join = lambda v: "|".join(sorted(set(v.dropna())))
    cur = (eval_keys[eval_keys["pipeline_project_id"] == pid]
           .groupby(["week", "rater_id"])
           .agg(current_market=("current_market", join), current_objective_name=("current_objective_name", join)))
    keys = keys.merge(cur.reset_index(), on=["week", "rater_id"], how="left")
    keys["current_market"] = keys["current_market"].replace("", pd.NA)
    return keys


def resolve(keys: pd.DataFrame, specs: dict) -> pd.DataFrame:
    if ms.COLUMN not in keys.columns:
        keys[ms.COLUMN] = pd.NA
    markets, rules, roster, roster_active, qmk, qmatch, sigs, po_ids, po_names = [], [], [], [], [], [], [], [], []
    for row in keys.itertuples(index=False):
        res = fs.get_resolver(row.pipeline_project_id)
        spec = specs.get(row.pipeline_project_id)
        raw_sig = getattr(row, ms.COLUMN)
        m, rule = res.resolve(row.rater_id, row.rating_queue_id, row.rating_queue_name,
                              signal=raw_sig, spec=spec)
        sigs.append(res.normalize_signal(raw_sig, spec) if spec else None)
        po_id, po_name = res.roster_objective(row.rater_id, m)  # informational only
        po_ids.append(po_id)
        po_names.append(po_name)
        markets.append(m)
        rules.append(rule)
        entry = res.rater_detail(row.rater_id)
        roster.append("|".join(sorted(entry.markets)) if entry else None)
        roster_active.append("|".join(sorted(entry.active_markets)) if entry else None)
        q, how = res.queue_markets(row.rating_queue_id, row.rating_queue_name)
        qmk.append("|".join(sorted(q)) if q else None)
        qmatch.append(how)
    out = keys.copy()
    out["current_market"] = out["current_market"].map(fs.norm_market).fillna(fs.UNMAPPED)
    out["market_signal_norm"] = sigs
    out["falcon_market"] = markets
    out["roster_po_id"] = po_ids
    out["roster_po_name"] = po_names
    out["falcon_rule"] = rules
    out["roster_markets"] = roster
    out["roster_active_markets"] = roster_active
    out["queue_markets"] = qmk
    out["queue_match"] = qmatch
    cur_ok = out["current_market"] != fs.UNMAPPED
    fal_ok = out["falcon_market"] != fs.UNMAPPED
    out["outcome"] = "both_unmapped"
    out.loc[cur_ok & fal_ok & (out["current_market"] == out["falcon_market"]), "outcome"] = "agree"
    out.loc[cur_ok & fal_ok & (out["current_market"] != out["falcon_market"]), "outcome"] = "disagree"
    out.loc[cur_ok & ~fal_ok, "outcome"] = "falcon_unmapped"
    out.loc[~cur_ok & fal_ok, "outcome"] = "falcon_only"
    return out


def summarise(res: pd.DataFrame) -> pd.DataFrame:
    pm = fs.load_project_map()
    piv = res.pivot_table(index="pipeline_project_id", columns="outcome", values="rows",
                          aggfunc="sum", fill_value=0)
    for c in ("agree", "disagree", "falcon_unmapped", "falcon_only", "both_unmapped"):
        if c not in piv.columns:
            piv[c] = 0
    piv["rows"] = piv[["agree", "disagree", "falcon_unmapped", "falcon_only", "both_unmapped"]].sum(axis=1)
    piv["raters"] = res.groupby("pipeline_project_id")["rater_id"].nunique()
    piv["current_coverage"] = (piv["agree"] + piv["disagree"] + piv["falcon_unmapped"]) / piv["rows"]
    piv["falcon_coverage"] = (piv["agree"] + piv["disagree"] + piv["falcon_only"]) / piv["rows"]
    both = piv["agree"] + piv["disagree"]
    piv["agreement_when_both_mapped"] = (piv["agree"] / both).where(both > 0)
    mapped = res[res["falcon_market"] != fs.UNMAPPED]
    piv["roster_po_coverage"] = (mapped[mapped["roster_po_id"].notna()].groupby("pipeline_project_id")["rows"].sum()
                                 / mapped.groupby("pipeline_project_id")["rows"].sum())
    piv.insert(0, "codename", [pm[p].codename if p in pm else None for p in piv.index])
    cols = ["codename", "rows", "raters", "current_coverage", "falcon_coverage",
            "agreement_when_both_mapped", "roster_po_coverage", "agree", "disagree", "falcon_unmapped",
            "falcon_only", "both_unmapped"]
    return piv[cols].reset_index().sort_values("pipeline_project_id")


def project_identity(project_ids) -> pd.DataFrame:
    rows = []
    for pid in sorted(project_ids):
        res = fs.get_resolver(pid)
        ident = res.identity
        rows.append({
            "pipeline_project_id": pid,
            "in_project_map": ident is not None,
            "codename": ident.codename if ident else None,
            "roster_srt_ids": len(res.roster),
            "roster_srt_multi_market": sum(1 for e in res.roster.values() if len(e.markets) > 1),
            "max_bill_ids": len(res.max_bill_ids),
            "queues_by_id": len(res.queue_by_id),
            "queues_multi_market": sum(1 for v in res.queue_by_id.values() if len(v) > 1),
            "project_markets": "|".join(sorted(res.project_markets)),
            "max_bills_without_market": "|".join(sorted(res.unmapped_max_bills)),
        })
    return pd.DataFrame(rows)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--refresh", action="store_true", help="pull the Falcon tables from Mode first")
    ap.add_argument("--project", action="append", default=[], help="pipeline_project_id (repeatable)")
    ap.add_argument("--since", help="only eval weeks >= YYYY-MM-DD (overrides --weeks)")
    ap.add_argument("--weeks", type=int, default=2, help="latest N eval weeks (default 2)")
    ap.add_argument("--out", help="output folder (default .cache/falcon_staging/compare_<ts>)")
    ap.add_argument("--market-signal", action="append", default=[], metavar="PID=JSON",
                    help="staging override of the DSL market_signal for one project (repeatable)")
    args = ap.parse_args()

    if args.refresh:
        print("refreshing Falcon staging cache from Mode:", fs.refresh())
    man = fs.manifest()
    if man is None:
        raise SystemExit("no Falcon staging cache yet - run with --refresh")
    print(f"Falcon staging cache refreshed at {man['refreshed_at']}: {man['rows']}")

    keys = load_eval_keys(set(args.project), args.since, max(1, args.weeks))

    # market_signal specs: masterfile DSL, overridden by --market-signal
    project_list = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False)
    overrides = {}
    for item in args.market_signal:
        pid, _, js = item.partition("=")
        overrides[pid.strip()] = ms.parse_spec({ms.KEY: json.loads(js)})
    specs, metas = {}, {}
    for pid in sorted(set(keys["pipeline_project_id"]) | set(overrides)):
        md = pu.get_project_metadata(pid, project_list)
        spec = overrides.get(pid) or (ms.parse_spec(md["project_config"]) if md else None)
        if spec is not None:
            if md is None:
                raise SystemExit(f"{pid}: market_signal declared but the project is not in the masterfile")
            specs[pid], metas[pid] = spec, md
    if specs:
        weeks = sorted(set(keys["week"].dropna()))
        print("market_signal projects:", {p: (sp.column, sp.mode) for p, sp in specs.items()}, "- rebuilding keys from raw")
        rebuilt = [load_signal_keys(p, metas[p], specs[p], weeks, keys) for p in specs]
        keys = pd.concat([keys[~keys["pipeline_project_id"].isin(specs)]] + [r for r in rebuilt if not r.empty],
                         ignore_index=True)
    res = resolve(keys, specs)
    out = Path(args.out) if args.out else fs.CACHE_DIR / f"compare_{datetime.now():%Y%m%d_%H%M%S}"
    out.mkdir(parents=True, exist_ok=True)

    summary = summarise(res)
    summary.to_csv(out / "summary_by_project.csv", index=False)
    (res.groupby(["pipeline_project_id", "falcon_rule"])["rows"].sum().unstack(fill_value=0)
        .reset_index().to_csv(out / "rules_by_project.csv", index=False))
    detail_cols = ["pipeline_project_id", "week", "rater_id", "rating_queue_id", "rating_queue_name",
                   ms.COLUMN, "market_signal_norm", "current_market", "current_objective_name", "falcon_market", "falcon_rule",
                   "roster_po_id", "roster_po_name",
                   "roster_markets", "roster_active_markets", "queue_markets", "queue_match", "rows"]
    for name, outcome in (("disagreements", "disagree"), ("falcon_unmapped", "falcon_unmapped"),
                          ("falcon_only", "falcon_only")):
        res.loc[res["outcome"] == outcome, detail_cols].sort_values(
            ["pipeline_project_id", "rows"], ascending=[True, False]).to_csv(out / f"{name}.csv", index=False)
    project_identity(res["pipeline_project_id"].unique()).to_csv(out / "project_identity.csv", index=False)

    pd.set_option("display.width", 250)
    pd.set_option("display.max_columns", 20)
    fmt = summary.copy()
    for c in ("current_coverage", "falcon_coverage", "agreement_when_both_mapped", "roster_po_coverage"):
        fmt[c] = fmt[c].map(lambda v: "" if pd.isna(v) else f"{v:.1%}")
    print(fmt.to_string(index=False))
    tot = res.groupby("outcome")["rows"].sum()
    print("\nTOTAL rows by outcome:", tot.to_dict())
    print("rows by Falcon rule:", res.groupby("falcon_rule")["rows"].sum().sort_values(ascending=False).to_dict())
    print(f"\nwritten to {out}")


if __name__ == "__main__":
    main()
