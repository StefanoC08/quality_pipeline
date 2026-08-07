import argparse
import sys
from pipeline_lib.logging_config import setup_logging
import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.lookups.objective_cache import objective_sync, cache_summary, ensure_local_cache
from pipeline_lib.lookups.queue_lookup import refresh_queue_lookup_cache
from pipeline_lib.powerbi import powerbi_refresh
from pipeline_lib.pipeline_utils import cleanup_snapshot_queue
from pipeline_lib.lookups.project_lookup import sync_project_statuses

# NOTE: rawdata_fetch / transform_rawdata / ql_sync are NOT imported at module level.
# Each of those modules loads the masterfile Excel file (pu.load_project_info(...)) as a
# module-level side effect on import, so importing them here would make even a bare
# `python main.py` or `python main.py --help` crash with a PermissionError whenever
# project_master_list.xlsx is open in Excel - before argparse ever runs. They are
# imported lazily inside main(), after argument parsing (and after the no-flag/help
# early-exit), so parsing and --help never touch the masterfile. objective_cache,
# queue_lookup, powerbi, project_lookup and pipeline_utils itself are verified NOT to
# load the masterfile at import time, so they stay here.


def cache_sync():
    """Refresh every Mode-backed lookup cache: objective/target SQLite + queue lookup CSV.

    Decoupled from the pipeline run by design: a normal --auto iteration works on the
    cached data; refresh happens only here (standalone --cache-sync) or when --auto is
    launched with --refresh-cache."""
    objective_sync()
    print("[INFO] Queue lookup cache refresh started")
    refresh_queue_lookup_cache()
    print("[INFO] Queue lookup cache refresh ended")


def print_cache_age():
    """Show how stale the cached lookups are when running without a refresh."""
    summary = cache_summary()
    if summary:
        refreshed = next(iter(summary.values()))["refreshed_at"]
        print(f"[INFO] Using cached lookups (objective cache refreshed {refreshed}; use --refresh-cache to update)")
    else:
        print("[WARN] No objective cache present - objective resolution will be UNMAPPED (run --cache-sync)")


def refresh_project_registry():
    """Reload the project list in every stage module.

    The stage modules snapshot the masterfile at IMPORT time - before the status sync
    at the top of --auto may have deprecated rows - so without this reload a freshly
    deprecated project would still be scanned/processed for one more iteration."""
    refreshed = pu.load_project_info(cfg.PROJECT_INFO_FILE_PATH, active_only=False)
    for module in (rawdata_fetch, transform_rawdata, ql_sync_module):
        module.project_list_df = refreshed

# --- Setup loggers
setup_logging()

# --- Main function
def main():
    parser = argparse.ArgumentParser(
        prog="main.py",
        description="Incremental ETL pipeline for weekly quality-evaluation exports: ingests raw "
                     "platform exports into the eval table, derives the QL table ladder, and "
                     "refreshes Power BI.",
        epilog=(
            "Examples:\n"
            "  python main.py --auto                  Run a full iteration (snapshot, enqueue, transform, ql, pbi)\n"
            "  python main.py --auto --refresh-cache  Same, refreshing the Mode-backed lookup caches first\n"
            "  python main.py --cache-sync            Refresh the lookup caches only, without running the pipeline\n"
        ),
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    group = parser.add_mutually_exclusive_group()

    group.add_argument('--auto', action='store_true',
                        help='Run a full pipeline iteration: project status sync, snapshot, enqueue, '
                             'transform, ql, pbi (in that order). Lookup caches are NOT refreshed '
                             'unless --refresh-cache is also given.')
    group.add_argument('--snapshot', action='store_true',
                        help='Only scan the raw data folders, hash their contents and record a snapshot')
    group.add_argument('--enqueue', action='store_true',
                        help='Only diff the last two snapshots and push new/changed files to the transform queue')
    group.add_argument('--cache-sync', action='store_true',
                        help='Refresh the Mode-backed lookup caches (objective/target SQLite + queue lookup CSV) '
                             'standalone, without running any other stage')
    group.add_argument('--transform', action='store_true',
                        help='Only transform all enqueued items and write the eval parquet')
    group.add_argument('--ql', action='store_true',
                        help='Only materialise the six QL level tables into Data_Tables (parquet + CSV)')
    group.add_argument('--pbi', action='store_true',
                        help='Only trigger the Power BI dataset refresh webhook')
    group.add_argument('--project-sync', action='store_true',
                        help='Only sync Mercury project statuses into the masterfile (flags closed projects '
                             'Deprecated; requires Excel + pywin32)')
    parser.add_argument('--refresh-cache', action='store_true',
                        help='Only meaningful together with --auto: refresh the lookup caches at the start '
                             'of the iteration before snapshot/enqueue/transform/ql run (default: reuse the '
                             'cached data as-is). Ignored by every other flag.')

    args = parser.parse_args()

    # No stage flag given (bare `python main.py`; `--help`/`-h` is handled by argparse
    # itself, which already prints help and exits 0 before we get here): show the full
    # help and exit cleanly without running any pipeline stage.
    stage_flags = ('auto', 'snapshot', 'enqueue', 'cache_sync', 'transform', 'ql', 'pbi', 'project_sync')
    if not any(getattr(args, flag) for flag in stage_flags):
        parser.print_help()
        sys.exit(0)

    # Deferred stage imports: only reached once we know a real stage flag was passed, so
    # a bare `python main.py` / `--help` never loads the masterfile. rawdata_fetch,
    # transform_rawdata and ql_sync must be bound as module globals (not locals) because
    # refresh_project_registry() (module-level function below) reaches them by name.
    global rawdata_fetch, transform_rawdata, ql_sync_module
    import pipeline_lib.rawdata_fetch as rawdata_fetch
    import pipeline_lib.transform_rawdata as transform_rawdata
    import pipeline_lib.ql_sync as ql_sync_module
    from pipeline_lib.rawdata_fetch import generate_rawdata_snapshot, compare_rawdata_snapshots
    from pipeline_lib.transform_rawdata import transform_enqueued_items
    from pipeline_lib.ql_sync import ql_sync

    print("QUALITY PIPELINE - Iteration Started")

    if args.auto:
        # Step 0: refresh project statuses from Mercury (via Mode). Deprecated projects
        # get an end date and drop out of the registry, so they stop being synced and no
        # further weekly raw folders are created. Non-fatal: with Mode or Excel COM
        # unavailable the iteration continues on the current masterfile.
        try:
            sync_result = sync_project_statuses()
            if sync_result.get("deprecated"):
                refresh_project_registry()
        except Exception as e:
            print(f"[WARN] Project status sync failed - continuing with the current masterfile: {e}")

        # Lookup caches: refreshed only on request (--refresh-cache) or standalone
        # (--cache-sync). A normal iteration runs on the cached data - objective/market
        # mappings are frozen into the parquet at transform time from whatever the cache
        # holds now. Either way, ensure_local_cache() rebuilds the local sqlite mirror
        # of the objective cache from the durable SharePoint CSVs first: the pipeline's
        # runtime can be an ephemeral container, so the local mirror may not have
        # survived since the last iteration even though nothing needs refreshing from Mode.
        if args.refresh_cache:
            cache_sync()
        else:
            ensure_local_cache()
            print_cache_age()

        generate_rawdata_snapshot()
        compare_rawdata_snapshots()
        transform_success_count = transform_enqueued_items()
        ql_success_count = ql_sync()
        # A successful AGGREGATE transform writes its report CSVs without touching the QL
        # stage, so transform successes alone also trigger the refresh.
        #COMMENTATO DA STEFANO#powerbi_refresh() if ql_success_count > 0 or transform_success_count > 0 else print("Power BI refresh skipped due to no QL updates.")
        cleanup_snapshot_queue()
    elif args.snapshot:
        generate_rawdata_snapshot()
    elif args.enqueue:
        compare_rawdata_snapshots()
    elif args.cache_sync:
        cache_sync()
    elif args.transform:
        transform_enqueued_items()
    elif args.ql:
        ql_sync()
    elif args.pbi:
        powerbi_refresh()
    elif args.project_sync:
        sync_project_statuses()

    print("QUALITY PIPELINE - Iteration Ended")

if __name__ == "__main__":
    main()