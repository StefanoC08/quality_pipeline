"""Set a top-level key of the `_project_config` JSON (DSL) of one or more masterfile rows.

    python utils/masterfile_set_dsl_key.py --project a01Hs00001ocUabIAE-0 \\
        --key market_signal --value '{"column": "source.market", "mode": "source"}'          # dry run
    python utils/masterfile_set_dsl_key.py ... --apply
    python utils/masterfile_set_dsl_key.py --project <id> --key market_signal --delete --apply

The value is JSON (an object, string, number...). An existing key is replaced and the old
value printed. The cell keeps its formatting (indented if it was, see
masterfile_format_config.py). A key with a validator is checked before writing
(market_signal -> pipeline_lib.market_signal.parse_spec).

Two passes, same recipe as pipeline_lib/lookups/project_lookup.py: openpyxl (data_only,
read-only) to find and parse, then Excel COM (pywin32) to write and save - openpyxl's save
would corrupt the workbook's external data connections. Close the masterfile in Excel first.
A timestamped copy of the masterfile is made next to it before writing.
"""
import argparse
import json
import shutil
import sys
import time
from datetime import datetime
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from openpyxl import load_workbook

import pipeline_lib.config as cfg
from pipeline_lib import market_signal

SHEET = "Project List"
COL_ID = "_pipeline_full_segment_id"
COL_CONFIG = "_project_config"
EXCEL_CELL_LIMIT = 32767
VALIDATORS = {market_signal.KEY: lambda v: market_signal.parse_spec({market_signal.KEY: v})}


def _indent_of(text: str):
    """Indentation used by an existing cell (None = compact one-liner)."""
    for line in text.splitlines()[1:]:
        stripped = line.lstrip(" ")
        if stripped:
            return len(line) - len(stripped)
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--project", action="append", required=True, help="pipeline full segment id (repeatable)")
    ap.add_argument("--key", required=True, help="top-level DSL key")
    g = ap.add_mutually_exclusive_group(required=True)
    g.add_argument("--value", help="JSON value")
    g.add_argument("--delete", action="store_true", help="remove the key")
    ap.add_argument("--masterfile", default=cfg.PROJECT_INFO_FILE_PATH)
    ap.add_argument("--apply", action="store_true", help="write via Excel COM (default: dry run)")
    args = ap.parse_args()

    value = None
    if not args.delete:
        value = json.loads(args.value)
        if args.key in VALIDATORS:
            VALIDATORS[args.key](value)  # raises on an invalid declaration

    # Pass 1 - read
    wb = load_workbook(args.masterfile, read_only=True, data_only=True)
    ws = wb[SHEET]
    header = {c.value: i for i, c in enumerate(next(ws.iter_rows(min_row=1, max_row=1)))}
    for col in (COL_ID, COL_CONFIG):
        if col not in header:
            sys.exit(f"column '{col}' not found in sheet '{SHEET}'")
    updates = {}
    for row_idx, row in enumerate(ws.iter_rows(min_row=2), start=2):
        pid = row[header[COL_ID]].value
        if pid is None or str(pid).strip() not in args.project:
            continue
        pid = str(pid).strip()
        raw = row[header[COL_CONFIG]].value or ""
        try:
            config = json.loads(raw) if raw else {}
        except json.JSONDecodeError as e:
            print(f"  SKIP {pid}: _project_config is not valid JSON ({e})")
            continue
        old = config.get(args.key, "<absent>")
        if args.delete:
            if args.key not in config:
                print(f"  {pid}: key '{args.key}' absent, nothing to delete")
                continue
            del config[args.key]
        else:
            if config.get(args.key) == value:
                print(f"  {pid}: '{args.key}' already set to that value")
                continue
            config[args.key] = value
        text = json.dumps(config, ensure_ascii=False, indent=_indent_of(raw))
        if json.loads(text) != config or len(text) > EXCEL_CELL_LIMIT:
            print(f"  SKIP {pid}: re-serialisation check failed or text too long")
            continue
        updates[row_idx] = (pid, text, old)
    wb.close()

    for row_idx, (pid, text, old) in updates.items():
        print(f"  row {row_idx} {pid}: {args.key}: {json.dumps(old)} -> "
              f"{'<deleted>' if args.delete else json.dumps(value)}")
    missing = sorted(set(args.project) - {u[0] for u in updates.values()})
    if missing:
        print(f"  not found / unchanged: {missing}")
    if not updates:
        return
    if not args.apply:
        print("\nDry run - masterfile unchanged. Re-run with --apply to write via Excel COM.")
        return

    src = Path(args.masterfile).resolve()
    backup = src.with_name(f"{src.stem}_backup_{datetime.now():%Y%m%d_%H%M%S}{src.suffix}")
    shutil.copy2(src, backup)
    print(f"\nBackup: {backup}")

    # Pass 2 - write via Excel COM
    import win32com.client as win32
    excel = win32.Dispatch("Excel.Application")
    excel.Visible = False
    excel.DisplayAlerts = False
    excel.EnableEvents = False
    try:
        wb_com = excel.Workbooks.Open(str(src))
        ws_com = None
        for _ in range(10):
            try:
                ws_com = wb_com.Sheets(SHEET)
                break
            except Exception:
                time.sleep(1.5)
        if ws_com is None:
            raise RuntimeError(f"Excel did not finish loading '{SHEET}'")
        col_config, col_id = header[COL_CONFIG] + 1, header[COL_ID] + 1
        for row_idx, (pid, text, _old) in updates.items():
            current_id = str(ws_com.Cells(row_idx, col_id).Value).strip()
            if current_id != pid:
                raise RuntimeError(f"row {row_idx}: expected {pid}, Excel shows {current_id} - aborting without saving")
            ws_com.Cells(row_idx, col_config).Value = text
        wb_com.Save()
        wb_com.Close()
        print(f"Saved: {len(updates)} row(s) updated in {src}")
    finally:
        excel.Quit()


if __name__ == "__main__":
    main()
