"""Pretty-print the `_project_config` JSON (DSL) cells of project_master_list.xlsx.

Re-serialises every row's `_project_config` with indentation (key order and values untouched,
non-ASCII kept as-is). The pipeline reads the cell with `json.loads`, which ignores whitespace,
so the formatted text is equivalent. Safety checks per row, otherwise the row is left alone:
  - the cell must be valid JSON (invalid ones are reported, never rewritten);
  - the re-parsed formatted text must equal the original parsed object;
  - the formatted text must fit Excel's 32767-char cell limit.
Rows already formatted are skipped, so re-running is a no-op.

Two passes, same recipe as pipeline_lib/lookups/project_lookup.py: openpyxl (data_only,
read-only) to find and parse, then Excel COM (pywin32) to write and save - openpyxl's save
would corrupt the workbook's external data connections. Close the masterfile in Excel first.
A timestamped copy of the masterfile is made next to it before writing.

    python utils/masterfile_format_config.py                  # dry run
    python utils/masterfile_format_config.py --indent 2 --apply
    python utils/masterfile_format_config.py --compact --apply   # opposite: one line per cell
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

SHEET = "Project List"
COL_ID = "_pipeline_full_segment_id"
COL_CONFIG = "_project_config"
EXCEL_CELL_LIMIT = 32767


def render(config, compact, indent):
    if compact:
        return json.dumps(config, ensure_ascii=False)
    return json.dumps(config, ensure_ascii=False, indent=indent)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--masterfile", default=cfg.PROJECT_INFO_FILE_PATH)
    parser.add_argument("--indent", type=int, default=2, help="spaces per level (default 2)")
    parser.add_argument("--compact", action="store_true", help="single-line JSON instead of indented")
    parser.add_argument("--apply", action="store_true", help="write via Excel COM (default: dry run)")
    args = parser.parse_args()

    # Pass 1 - read
    wb = load_workbook(args.masterfile, read_only=True, data_only=True)
    ws = wb[SHEET]
    header = {c.value: i for i, c in enumerate(next(ws.iter_rows(min_row=1, max_row=1)))}
    for col in (COL_ID, COL_CONFIG):
        if col not in header:
            sys.exit(f"column '{col}' not found in sheet '{SHEET}'")

    updates = {}  # excel row number -> (label, new_text)
    unchanged = 0
    for row_idx, row in enumerate(ws.iter_rows(min_row=2), start=2):
        raw = row[header[COL_CONFIG]].value
        if raw is None or not str(raw).strip():
            continue
        pid = str(row[header[COL_ID]].value or f"row {row_idx}").strip()
        try:
            config = json.loads(raw)
        except (json.JSONDecodeError, TypeError) as e:
            print(f"  SKIP {pid} (row {row_idx}): not valid JSON ({e})")
            continue
        new_text = render(config, args.compact, args.indent)
        if new_text == raw:
            unchanged += 1
            continue
        if json.loads(new_text) != config:
            print(f"  SKIP {pid} (row {row_idx}): round-trip mismatch")
            continue
        if len(new_text) > EXCEL_CELL_LIMIT:
            print(f"  SKIP {pid} (row {row_idx}): {len(new_text)} chars exceeds Excel's {EXCEL_CELL_LIMIT} limit")
            continue
        updates[row_idx] = (pid, new_text, len(str(raw)))
    wb.close()

    for row_idx, (pid, text, old_len) in updates.items():
        print(f"  row {row_idx} {pid}: {old_len} -> {len(text)} chars, {text.count(chr(10)) + 1} lines")
    print(f"\n{len(updates)} row(s) to reformat, {unchanged} already in the target format.")
    if not updates:
        return
    if not args.apply:
        print("Dry run - masterfile unchanged. Re-run with --apply to write via Excel COM.")
        return

    # Pass 2 - write via Excel COM
    import win32com.client as win32
    abs_path = Path(args.masterfile).resolve()
    backup = abs_path.with_name(f"{abs_path.stem}-preformat-{datetime.now():%Y%m%d-%H%M%S}{abs_path.suffix}")
    shutil.copy2(abs_path, backup)
    print(f"Backup: {backup}")

    excel = win32.Dispatch("Excel.Application")
    excel.Visible = False
    excel.DisplayAlerts = False
    excel.EnableEvents = False
    try:
        wb_com = excel.Workbooks.Open(str(abs_path))
        ws_com = None
        for _ in range(10):
            try:
                ws_com = wb_com.Sheets(SHEET)
                break
            except Exception:
                time.sleep(1.5)
        if ws_com is None:
            raise RuntimeError(f"Excel did not finish loading '{SHEET}'")
        col_config = header[COL_CONFIG] + 1
        col_id = header[COL_ID] + 1
        for row_idx, (pid, text, _old) in updates.items():
            current_id = str(ws_com.Cells(row_idx, col_id).Value or f"row {row_idx}").strip()
            if current_id != pid:
                raise RuntimeError(f"row {row_idx}: expected {pid}, Excel shows {current_id} - aborting without saving")
            ws_com.Cells(row_idx, col_config).Value = text
        wb_com.Save()
        wb_com.Close()
        print(f"Saved: {len(updates)} row(s) updated in {abs_path}")
    finally:
        excel.Quit()


if __name__ == "__main__":
    main()
