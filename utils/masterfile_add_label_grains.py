"""Add label-ladder source grains to PREAGGREGATED rows of project_master_list.xlsx.

For each --project (pipeline full segment id), parses the row's `_project_config` JSON
and adds `module_config.source_grains["<label level>"]` entries that copy the
`file_pattern` of their standard twin (cfg.QL_LABEL_TWIN: contributor_label <-
contributor, project_label <- project, ...). Entries already present are left alone.

Two passes, same recipe as pipeline_lib/lookups/project_lookup.py: openpyxl
(data_only, read-only) to locate rows and parse the JSON, then Excel COM (pywin32) to
write the cell and save - openpyxl's save would corrupt the workbook's external data
connections. Excel must be able to open the file (close it first).

    python utils/masterfile_add_label_grains.py --project a01Hs00001q1a2uIAA-0 \\
        --grain contributor_label --grain project_label              # dry run
    python utils/masterfile_add_label_grains.py ... --apply
"""
import argparse
import json
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from openpyxl import load_workbook

import pipeline_lib.config as cfg

SHEET = "Project List"
COL_ID = "_pipeline_full_segment_id"
COL_CONFIG = "_project_config"


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", action="append", required=True, help="pipeline full segment id (repeatable)")
    parser.add_argument("--grain", action="append", required=True,
                        help="label-ladder level to add (repeatable), e.g. contributor_label")
    parser.add_argument("--masterfile", default=cfg.PROJECT_INFO_FILE_PATH)
    parser.add_argument("--apply", action="store_true", help="write via Excel COM (default: dry run)")
    args = parser.parse_args()

    bad = [g for g in args.grain if g not in cfg.QL_LABEL_LEVELS]
    if bad:
        sys.exit(f"unknown label level(s) {bad}; expected among {cfg.QL_LABEL_LEVELS}")

    # Pass 1 - read
    wb = load_workbook(args.masterfile, read_only=True, data_only=True)
    ws = wb[SHEET]
    header = {c.value: i for i, c in enumerate(next(ws.iter_rows(min_row=1, max_row=1)))}
    for col in (COL_ID, COL_CONFIG):
        if col not in header:
            sys.exit(f"column '{col}' not found in sheet '{SHEET}'")
    updates = {}  # excel row number -> (project_id, new_json_text)
    for row_idx, row in enumerate(ws.iter_rows(min_row=2), start=2):
        pid = row[header[COL_ID]].value
        if pid is None or str(pid).strip() not in args.project:
            continue
        pid = str(pid).strip()
        raw = row[header[COL_CONFIG]].value
        try:
            config = json.loads(raw) if raw else {}
        except json.JSONDecodeError as e:
            print(f"  SKIP {pid}: _project_config is not valid JSON ({e})")
            continue
        grains = config.setdefault("module_config", {}).setdefault("source_grains", {})
        if not grains and "aggregation_levels" in config["module_config"]:
            grains = config["module_config"]["aggregation_levels"]  # legacy key, same shape
        added = []
        for level in args.grain:
            if level in grains:
                continue
            twin = cfg.QL_LABEL_TWIN[level]
            if twin not in grains:
                print(f"  SKIP {pid}: '{level}' needs twin '{twin}' declared, not found")
                continue
            grains[level] = dict(grains[twin])
            added.append(level)
        if added:
            updates[row_idx] = (pid, json.dumps(config, ensure_ascii=False), added)
        else:
            print(f"  {pid}: nothing to add")
    wb.close()

    for row_idx, (pid, text, added) in updates.items():
        print(f"  row {row_idx} {pid}: + {added}")
        print("    " + text)
    missing = sorted(set(args.project) - {u[0] for u in updates.values()})
    if missing:
        print(f"  not found / unchanged: {missing}")
    if not updates:
        return
    if not args.apply:
        print("\nDry run - masterfile unchanged. Re-run with --apply to write via Excel COM.")
        return

    # Pass 2 - write via Excel COM
    import win32com.client as win32
    abs_path = str(Path(args.masterfile).resolve())
    excel = win32.Dispatch("Excel.Application")
    excel.Visible = False
    excel.DisplayAlerts = False
    excel.EnableEvents = False
    try:
        wb_com = excel.Workbooks.Open(abs_path)
        ws_com = None
        for _ in range(10):
            try:
                ws_com = wb_com.Sheets(SHEET)
                break
            except Exception:
                time.sleep(1.5)
        if ws_com is None:
            raise RuntimeError(f"Excel did not finish loading '{SHEET}'")
        col_config_1based = header[COL_CONFIG] + 1
        col_id_1based = header[COL_ID] + 1
        for row_idx, (pid, text, _added) in updates.items():
            current_id = str(ws_com.Cells(row_idx, col_id_1based).Value).strip()
            if current_id != pid:
                raise RuntimeError(f"row {row_idx}: expected {pid}, Excel shows {current_id} - aborting without saving")
            ws_com.Cells(row_idx, col_config_1based).Value = text
        wb_com.Save()
        wb_com.Close()
        print(f"\nSaved: {len(updates)} row(s) updated in {abs_path}")
    finally:
        excel.Quit()


if __name__ == "__main__":
    main()
