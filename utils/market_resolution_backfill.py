"""Backfill the *_market-resolution_<ts>.jsonl traceability files (schema 2) and retire the
Mercury-era *_po-resolution_<ts>.jsonl ones.

    python utils/market_resolution_backfill.py                      # dry run, weeks >= 2026-10-02
    python utils/market_resolution_backfill.py --apply              # write new files (+ report section)
    python utils/market_resolution_backfill.py --apply --delete-legacy   # ... and remove EVERY
                                                                    # *_po-resolution_* file (zip backup first)

For every transformed queue item of a reporting week >= --since (latest item per raw file):
  * eval items: the entries are rebuilt from the item's FROZEN eval parquet (market,
    market_rule, queue, signal, informational PO - exactly what the transform wrote);
  * PREAGGREGATED items (ql_sync "aggregate", only the item that did the week's work): from the
    week's ql-contributor parquet (rater, frozen market, PO); the rule is not stored there, so it
    is recomputed with the current resolver when that gives the frozen market, else
    "source_market".
The Falcon facts in each entry (roster rows, queue markets/max-bills) come from the CURRENT
cache, not from the run that froze the market: entries carry detail_source "backfill".
The new file is written next to the raw file, its legacy/previous sidecars are removed, and the
raw file's latest *_report_<ts>.txt gets its OBJECTIVE RESOLUTION DETAIL section replaced by the
new MARKET RESOLUTION summary. Nothing under PIPELINE_ROOT_PATH is written.
"""
import argparse
import glob
import json
import os
import re
import sys
import zipfile
from datetime import datetime

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402

import pipeline_lib.config as cfg  # noqa: E402
import pipeline_lib.pipeline_utils as pu  # noqa: E402
from pipeline_lib.lookups import market_resolution as mr  # noqa: E402
from pipeline_lib.transform_rawdata import _section, _win_long_path as _long  # noqa: E402

QUEUE = os.path.join(cfg.PIPELINE_ROOT_PATH, "Pipeline_State", "queues", "transformation_queue.csv")
PARQUET = os.path.join(cfg.PIPELINE_ROOT_PATH, "Data_Tables", "parquet")
EVAL_COLS = ["rater_id", "rating_queue_id", "rating_queue_name", "market_signal", "market", "market_rule",
             "project_objective_id", "project_objective_name"]
_SECTION = re.compile(r"--- OBJECTIVE RESOLUTION DETAIL -+\n.*?(?=\n--- |\Z)", re.S)


def _week(value):
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return pd.to_datetime(value, format=fmt)
        except (ValueError, TypeError):
            continue
    return pd.NaT


def _items(since):
    q = pd.read_csv(QUEUE, dtype=str)
    q["wk"] = q["data_week"].map(_week)
    q = q[(q["transform_status"] == "transformed") & (q["wk"] >= since)].copy()
    q["n"] = pd.to_numeric(q["item_id"])
    # latest item per raw file
    return q.sort_values("n").drop_duplicates(["project_id", "wk", "filename"], keep="last")


def _frame(item, resolver):
    """(frame, kind) of the frozen outcome for one queue item, or (None, reason)."""
    pid, wk = item.project_id, item.wk.strftime("%Y-%m-%d")
    info = json.loads(item.transform_info) if isinstance(item.transform_info, str) and item.transform_info else {}
    outs = json.loads(item.output_filenames) if isinstance(item.output_filenames, str) and item.output_filenames else []
    if str(item.ql_sync).lower() == "aggregate":
        if info.get("deduplicated_by_item"):
            return None, "preagg_dedup"
        f = os.path.join(PARQUET, pid, wk, f"{pid}_{wk}_ql-contributor.parquet")
        if not os.path.exists(f):
            return None, "preagg_no_contributor"
        d = pd.read_parquet(f)
        if "rater_id" not in d.columns or "market" not in d.columns:
            return None, "preagg_no_rater"
        d = d.reindex(columns=["rater_id", "market", "project_objective_id", "project_objective_name"])
        rules = []
        for rater, market in zip(d["rater_id"], d["market"]):
            m, rule = resolver.resolve(rater)
            rules.append(rule if m == market else "source_market")
        d["market_rule"] = rules
        return d, "preaggregated"
    paths = [os.path.join(PARQUET, pid, wk, o) for o in outs if o.endswith("_ql-eval.parquet")]
    paths = [p for p in paths if os.path.exists(p)]
    if not paths:
        return None, "no_eval_parquet"
    frames = []
    for p in paths:
        d = pd.read_parquet(p)
        frames.append(d.reindex(columns=EVAL_COLS))
    return pd.concat(frames, ignore_index=True), "eval"


def _patch_report(folder, rawfilename, detail, new_name):
    reports = sorted(glob.glob(os.path.join(glob.escape(folder), glob.escape(rawfilename)) + "_report_*.txt"))
    if not reports:
        return False
    path = reports[-1]
    with open(_long(path), "r", encoding="cp1252", errors="replace") as f:
        text = f.read()
    block = (_section("MARKET RESOLUTION").lstrip("\n") + mr.resolution_summary(detail)
             + f"Detail: {new_name} in this folder (backfilled {datetime.now():%Y-%m-%d})\n")
    if _SECTION.search(text):
        text = _SECTION.sub(lambda _: block, text, count=1)
    elif "--- MARKET RESOLUTION" in text:
        text = re.sub(r"--- MARKET RESOLUTION -+\n.*?\n*(?=\n--- |\Z)", lambda _: block, text, count=1, flags=re.S)
    else:
        return False
    with open(_long(path), "w", encoding="cp1252", errors="replace") as f:
        f.write(text)
    return True


def _legacy_files():
    return glob.glob(os.path.join(glob.escape(cfg.RAWDATA_ROOT_PATH), "*", "*",
                                  f"*_{mr.LEGACY_RESOLUTION_FILE_TAG}_*.jsonl"))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since", default="2026-10-02")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--delete-legacy", action="store_true",
                    help="remove every *_po-resolution_* file under RAWDATA_ROOT_PATH (zip backup first)")
    ap.add_argument("--backup-dir", default=r"C:\quality_backup")
    a = ap.parse_args()

    mr.ensure_local_cache()
    items = _items(pd.Timestamp(a.since))
    stamp = pd.Timestamp.now(tz="UTC").strftime("%Y%m%d%H%M%S")

    # Back up EVERY legacy sidecar before anything is removed (the per-item loop below
    # replaces them, --delete-legacy removes the rest).
    legacy = _legacy_files()
    if a.apply and legacy:
        os.makedirs(a.backup_dir, exist_ok=True)
        zpath = os.path.join(a.backup_dir, f"po_resolution_legacy_{stamp}.zip")
        with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as z:
            for f in legacy:
                z.write(_long(f), os.path.relpath(f, cfg.RAWDATA_ROOT_PATH))
        with zipfile.ZipFile(zpath) as z:
            if len(z.namelist()) != len(legacy) or z.testzip() is not None:
                raise SystemExit(f"backup zip incomplete: {zpath} - nothing removed")
        print(f"backed up {len(legacy)} legacy files to {zpath}")
    counts, written, reports = {}, 0, 0
    for item in items.itertuples(index=False):
        resolver = mr.get_resolver(item.project_id)
        frame, kind = _frame(item, resolver)
        counts[kind] = counts.get(kind, 0) + 1
        if frame is None:
            continue
        detail = mr.resolution_detail_frame(resolver, frame, source="backfill")
        if not detail:
            counts["empty_detail"] = counts.get("empty_detail", 0) + 1
            continue
        folder = pu.get_week_folder(item.wk, item.project_id, cfg.RAWDATA_ROOT_PATH)["path"]
        if not os.path.isdir(folder):
            counts["raw_folder_missing"] = counts.get("raw_folder_missing", 0) + 1
            continue
        rawfilename = item.filename.rsplit(".", 1)[0]
        new_name = mr.resolution_file_name(rawfilename, stamp)
        if not a.apply:
            written += 1
            continue
        for old in mr.resolution_files(folder, rawfilename):
            os.remove(_long(old))
        mr.write_resolution_file(_long(os.path.join(folder, new_name)), detail)
        written += 1
        reports += _patch_report(folder, rawfilename, detail, new_name)

    print(f"items >= {a.since}: {len(items)} | by kind: {counts}")
    print(f"{'written' if a.apply else 'would write'}: {written} market-resolution files"
          + (f" | reports patched: {reports}" if a.apply else ""))

    left = _legacy_files()
    print(f"legacy *_{mr.LEGACY_RESOLUTION_FILE_TAG}_* files left: {len(left)}")
    if a.delete_legacy and left:
        if not a.apply:
            print("  (dry run: they would be zipped and removed)")
            return
        for f in left:
            os.remove(_long(f))
        print(f"  removed {len(left)} (all in the backup zip above)")


if __name__ == "__main__":
    main()
