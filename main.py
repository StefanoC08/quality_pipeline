import argparse
from pipeline_lib.logging_config import setup_logging
from pipeline_lib.rawdata_fetch import generate_rawdata_snapshot, compare_rawdata_snapshots
from pipeline_lib.transform_rawdata import transform_enqueued_items
from pipeline_lib.olap_sync import olap_sync
from pipeline_lib.objective_cache import objective_sync
from pipeline_lib.powerbi import powerbi_refresh
from pipeline_lib.pipeline_utils import cleanup_snapshot_queue
from pipeline_lib.project_lookup import sync_project_statuses

# --- Setup loggers
setup_logging()

# --- Main function
def main():
    parser = argparse.ArgumentParser(description="Run steps of the QUALITY PIPELINE.")
    group = parser.add_mutually_exclusive_group(required=True)
    
    group.add_argument('--auto', action='store_true', help='Run all steps of the pipeline')
    group.add_argument('--snapshot', action='store_true', help='Only generate the raw data snapshot')
    group.add_argument('--enqueue', action='store_true', help='Only compare snapshots and enqueue items')
    group.add_argument('--objective-sync', action='store_true', help='Only rebuild the project-objective / target lookup cache')
    group.add_argument('--transform', action='store_true', help='Only transform enqueued items')
    group.add_argument('--olap', action='store_true', help='Only sync OLAP reports')
    group.add_argument('--pbi', action='store_true', help='Only refresh Power BI dataset')
    group.add_argument('--project-sync', action='store_true', help='Flag closed Mercury projects as Deprecated in the masterfile')

    args = parser.parse_args()

    print("QUALITY PIPELINE - Iteration Started")

    if args.auto:
        generate_rawdata_snapshot()
        compare_rawdata_snapshots()
        # Objective/target mappings are frozen into the parquet at transform time, so the
        # cache must be rebuilt BEFORE transform. A failed refresh is not fatal: the stage
        # logs and the previous (stale) cache stays in use.
        objective_sync()
        transform_success_count = transform_enqueued_items()
        success_count = olap_sync()
        powerbi_refresh() if success_count > 0 or transform_success_count > 0 else print("Power BI refresh skipped due to no OLAP updates.")
        cleanup_snapshot_queue()
    elif args.snapshot:
        generate_rawdata_snapshot()
    elif args.enqueue:
        compare_rawdata_snapshots()
    elif args.objective_sync:
        objective_sync()
    elif args.transform:
        transform_enqueued_items()
    elif args.olap:
        olap_sync()
    elif args.pbi:
        powerbi_refresh()
    elif args.project_sync:
        sync_project_statuses()

    print("QUALITY PIPELINE - Iteration Ended")

if __name__ == "__main__":
    main()