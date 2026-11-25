"""Add the informational max_bill_id column to already-written QL tables (no recompute).

    python utils/ql_backfill_max_bill.py                 # dry run, weeks >= 2026-10-02
    python utils/ql_backfill_max_bill.py --apply         # zip backup of every touched file, then rewrite

Every pipeline-grain QL table (not ql-eval, not the mercury-grain ql-project/ql-project-label)
of a reporting week >= --since that carries a `market` column gets max_bill_id inserted right
after it, exactly as ql_sync.write_ql_table now does (ql_sync.add_max_bill_column: CURRENT
Falcon cache, (project, market) -> max-bill). The parquet is the source; parquet and CSV are
rewritten together through the same writers write_ql_table uses. Files already carrying the
column are rewritten with the current value (idempotent).
"""
import argparse
import glob
import os
import sys
import zipfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402

import pipeline_lib.config as cfg  # noqa: E402
import pipeline_lib.pipeline_utils as pu  # noqa: E402
from pipeline_lib import ql_sync  # noqa: E402
from pipeline_lib.lookups import market_resolution as mr  # noqa: E402


def _targets(since):
    out = []
    for f in glob.glob(os.path.join(cfg.QL_PARQUET_DIR_PATH, "*", "*", "*_ql-*.parquet")):
        week = os.path.basename(os.path.dirname(f))
        if week < since or f.endswith("_ql-eval.parquet"):
            continue
        tag = f.rsplit("_ql-", 1)[1][:-len(".parquet")]
        level = tag.replace("-", "_")
        if level in cfg.QL_PROJECT_GRAIN_LEVELS:
            continue
        owner = os.path.basename(os.path.dirname(os.path.dirname(f)))
        csv = os.path.join(cfg.QL_CSV_DIR_PATH, owner, week, os.path.basename(f)[:-len(".parquet")] + ".csv")
        out.append((f, csv, owner, week, level))
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--since", default="2026-10-02")
    ap.add_argument("--apply", action="store_true")
    ap.add_argument("--backup-dir", default=r"C:\quality_backup")
    a = ap.parse_args()

    mr.ensure_local_cache()
    todo, skipped, nulls = [], 0, 0
    for pq, csv, owner, week, level in _targets(a.since):
        df = pd.read_parquet(pq)
        if "market" not in df.columns:
            skipped += 1
            continue
        out = ql_sync.add_max_bill_column(df, owner, level)
        nulls += int(out["max_bill_id"].isna().sum())
        todo.append((pq, csv, out))
    print(f"files to rewrite: {len(todo)} (parquet + csv each) | without market column: {skipped} | "
          f"rows with max_bill_id NULL: {nulls}")
    if not a.apply or not todo:
        if not a.apply:
            print("dry run - nothing written (use --apply)")
        return

    os.makedirs(a.backup_dir, exist_ok=True)
    stamp = pd.Timestamp.now().strftime("%Y%m%d_%H%M%S")
    zpath = os.path.join(a.backup_dir, f"ql_max_bill_backfill_{stamp}.zip")
    root = cfg.PIPELINE_ROOT_PATH
    files = [p for pq, csv, _ in todo for p in (pq, csv) if os.path.exists(p)]
    with zipfile.ZipFile(zpath, "w", zipfile.ZIP_DEFLATED) as z:
        for p in files:
            z.write(p, os.path.relpath(p, root))
    with zipfile.ZipFile(zpath) as z:
        if len(z.namelist()) != len(files) or z.testzip() is not None:
            raise SystemExit(f"backup zip incomplete: {zpath} - nothing rewritten")
    print(f"backed up {len(files)} files to {zpath}")

    for pq, csv, out in todo:
        ql_sync._write_parquet_atomic(out, pq)
        pu.save_df_to_filepath(out, csv)
    print(f"rewrote {len(todo)} tables")


if __name__ == "__main__":
    main()
