"""Backup of the Mercury tables the objective/market resolution depends on (Mercury deprecation).

Writes a dated folder under Pipeline_State/backup/mercury_<YYYYMMDD_HHMMSS>/ (SharePoint-synced,
durable; never overwrites an existing backup):

  derived/   copy of the production objective cache exactly as the resolver uses it today
             (objective_cache_*.csv + cache_manifest.json + queue_lookup_cache.csv) - enough to
             reproduce the current resolution without Mercury.
  raw/       the Mercury SOURCE tables pulled from Mode with all columns, scoped to the Appen
             account (same scope as pipeline_lib/sql/mode/), so the derivations can be redone
             or changed later:
               project_sl                    projects
               dim_project_objective         project objectives (gold)
               project_objective_sl          project objectives (silver, used by queue_objective)
               dtl_project_objective_target  ALL target rows (history + inactive, not only the
                                             one in force)
               project_workstream_sl         workstreams = SRT rating queues -> objective
  manifest.json  rowcount + sha256 per file, source query, timestamp.

The contributor tables (client_tool_account_sl, contributor_project_sl) are NOT pulled raw:
they hold contributor data and are backed up only through the derived srt_cta / cta_objective
cache (id columns only).

Mode: runs through MODE_REPORT_TOKEN on query slots 3-6 (slot 0 is left alone - the --auto
status sync uses it); the next --cache-sync re-patches them. Don't run during a --cache-sync.

    python utils/mercury_backup.py              # derived + raw
    python utils/mercury_backup.py --derived-only
"""
import argparse
import csv
import hashlib
import json
import os
import shutil
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pipeline_lib.config as cfg
from pipeline_lib.lookups.mode_client import ModeClient

ACCOUNT = "001TR00000CU8nnYAD"
_P = "core_prd.mercury_salesforce_silver.project_sl"
_PO_GOLD = "core_prd.mercury_salesforce_gold.dim_project_objective"

RAW_QUERIES = {
    "project_sl": (3, f"SELECT * FROM {_P} WHERE account_sf_id = '{ACCOUNT}'"),
    "dim_project_objective": (4, f"""
        SELECT po.* FROM {_PO_GOLD} po
        JOIN {_P} p ON p.sf_id = po.project_sf_id
        WHERE p.account_sf_id = '{ACCOUNT}'"""),
    "project_objective_sl": (5, f"""
        SELECT po.* FROM core_prd.mercury_salesforce_silver.project_objective_sl po
        JOIN {_P} p ON p.sf_id = po.project_sf_id
        WHERE p.account_sf_id = '{ACCOUNT}'"""),
    "dtl_project_objective_target": (6, f"""
        SELECT t.* FROM core_prd.mercury_salesforce_gold.dtl_project_objective_target t
        JOIN {_PO_GOLD} po ON po.sf_id = t.project_objective_sf_id
        JOIN {_P} p ON p.sf_id = po.project_sf_id
        WHERE p.account_sf_id = '{ACCOUNT}'"""),
    "project_workstream_sl": (3, f"""
        SELECT pws.* FROM core_prd.mercury_salesforce_silver.project_workstream_sl pws
        JOIN core_prd.mercury_salesforce_silver.project_objective_sl po
          ON po.sf_id = pws.project_objective_sf_id
        JOIN {_P} p ON p.sf_id = po.project_sf_id
        WHERE p.account_sf_id = '{ACCOUNT}'"""),
}


def _sha(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _rows(path: Path) -> int:
    with open(path, encoding="utf-8", newline="") as f:
        return max(sum(1 for _ in csv.reader(f)) - 1, 0)


def backup_derived(dest: Path) -> dict:
    src = Path(cfg.STATE_CACHE_DIR_PATH)
    dest.mkdir(parents=True)
    files = sorted(src.glob("objective_cache_*.csv")) + [src / "cache_manifest.json", src / "queue_lookup_cache.csv"]
    out = {}
    for f in files:
        if not f.exists():
            print(f"  WARNING: {f.name} missing, skipped")
            continue
        shutil.copy2(f, dest / f.name)
        out[f"derived/{f.name}"] = {"sha256": _sha(dest / f.name),
                                    "rows": _rows(dest / f.name) if f.suffix == ".csv" else None}
        print(f"  derived/{f.name}: {out[f'derived/{f.name}']['rows']} rows")
    return out


def backup_raw(dest: Path) -> dict:
    dest.mkdir(parents=True)
    client = ModeClient(os.getenv("MODE_REPORT_TOKEN", ""), label="mercury-backup")
    out = {}
    for name, (slot, sql) in RAW_QUERIES.items():
        print(f"  pulling {name} (slot {slot})...")
        df = client.run_sql(sql, query_index=slot)
        path = dest / f"{name}.csv"
        df.to_csv(path, index=False, encoding="utf-8")
        out[f"raw/{name}.csv"] = {"sha256": _sha(path), "rows": len(df),
                                  "columns": len(df.columns), "sql": " ".join(sql.split())}
        print(f"  raw/{name}.csv: {len(df)} rows x {len(df.columns)} cols")
    return out


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--derived-only", action="store_true", help="skip the Mode pull of the raw tables")
    args = ap.parse_args()

    ts = datetime.now()
    root = Path(cfg.PIPELINE_STATE_PATH) / "backup" / f"mercury_{ts:%Y%m%d_%H%M%S}"
    print(f"backup -> {root}")
    files = backup_derived(root / "derived")
    if not args.derived_only:
        files.update(backup_raw(root / "raw"))
    manifest = {"created_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                "account_sf_id": ACCOUNT, "files": files}
    (root / "manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    print(f"done: {len(files)} file(s) in {root}")


if __name__ == "__main__":
    main()
