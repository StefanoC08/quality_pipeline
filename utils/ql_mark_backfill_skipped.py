"""One-shot deploy helper for the QL stage's no-backfill decision.

Marks every already-transformed queue row whose ql_sync is empty as
"skipped_backfill", so the first `python main.py --ql` only picks up items
transformed AFTER the QL stage was introduced. Run once, pipeline stopped,
right before the first run that includes the --ql stage.

Historical weeks stay recoverable afterwards with:
    TransformationQueueManager(...).reset_ql_sync(item_ids=[...])
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pipeline_lib.config as cfg
from pipeline_lib.queues import TransformationQueueManager


def main():
    queue = TransformationQueueManager(cfg.QUEUE_TRANSFORMATION_FILE_PATH)
    ready_before = queue.count(status="ql_sync_ready")
    marked = queue.mark_ql_backfill_skipped()
    ready_after = queue.count(status="ql_sync_ready")
    print(f"Queue file      : {cfg.QUEUE_TRANSFORMATION_FILE_PATH}")
    print(f"Rows marked     : {marked} (transformed, ql_sync was empty)")
    print(f"ql_sync_ready   : {ready_before} -> {ready_after}")


if __name__ == "__main__":
    main()
