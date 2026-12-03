import argparse
import getpass
import logging
import os
import platform
import socket
import subprocess
import sys
import time
from pipeline_lib.logging_config import setup_logging
import pipeline_lib.config as cfg
import pipeline_lib.pipeline_utils as pu
from pipeline_lib.lookups import market_resolution
from pipeline_lib.lookups.objective_cache import ensure_local_cache as ensure_objective_cache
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
    """Refresh every Mode-backed lookup cache: the Falcon market cache (roster, queue ->
    market, programs, quality targets) + queue lookup CSV.

    Decoupled from the pipeline run by design: a normal --auto iteration works on the
    cached data; refresh happens only here (standalone --cache-sync) or when --auto is
    launched with --refresh-cache. The Mercury objective cache is NOT refreshed any more
    (Mercury cutover 2026-11-16): its CSVs stay as a static, read-only snapshot (project
    names for the QL ladder, fallback for pre-freezing parquet)."""
    print("[INFO] Falcon market cache refresh started")
    print(f"[INFO] Falcon market cache: {market_resolution.refresh_cache()}")
    print("[INFO] Queue lookup cache refresh started")
    refresh_queue_lookup_cache()
    print("[INFO] Queue lookup cache refresh ended")


def print_cache_age():
    """Show how stale the cached lookups are when running without a refresh."""
    refreshed = market_resolution.cache_refreshed_at()
    if refreshed:
        print(f"[INFO] Using cached lookups (Falcon market cache refreshed {refreshed}; use --refresh-cache to update)")
    else:
        print("[WARN] No Falcon market cache present - market resolution will be UNMAPPED (run --cache-sync)")
        logger.warning("No Falcon market cache present - market resolution will be UNMAPPED (run --cache-sync)")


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
logger = logging.getLogger(__name__)

# --- Crash visibility. The pipeline runs unattended under a scheduler whose stdout /
# stderr nobody sees: the rotating pipeline.log is the only shared observability. Every
# exception that escapes must therefore land there, not just on stderr.
_default_excepthook = sys.excepthook


def _log_uncaught_exception(exc_type, exc_value, exc_tb):
    """sys.excepthook: log whatever escapes even outside main() (import-time errors after
    logging setup, ...) to the shared log before the default hook prints it to stderr.
    Skips exceptions main() already logged (flagged with `_pipeline_logged`) so a crash
    isn't written twice, and Ctrl-C."""
    already_logged = getattr(exc_value, "_pipeline_logged", False)
    if not (issubclass(exc_type, KeyboardInterrupt) or already_logged):
        logging.getLogger().critical(
            "Uncaught exception - pipeline process terminating",
            exc_info=(exc_type, exc_value, exc_tb),
        )
    _default_excepthook(exc_type, exc_value, exc_tb)


sys.excepthook = _log_uncaught_exception

_REPO_ROOT = os.path.dirname(os.path.abspath(__file__))


def _git(*git_args):
    """Run a git command in the repo root; any failure (no git, not a repo, timeout, ...)
    returns None and never raises - the banner must not be able to break a run."""
    try:
        proc = subprocess.run(
            ["git", *git_args], cwd=_REPO_ROOT, capture_output=True, text=True, timeout=5,
        )
    except Exception:
        return None
    return proc.stdout.strip() if proc.returncode == 0 else None


def _run_banner(args):
    """Log ONE INFO line identifying this run: host, OS user, Python, repo commit and
    whether the working tree is dirty, CLI flags. It goes to the log FILE on purpose: the
    console prints are invisible on the scheduled runner, and the incident that motivated
    this was a runner silently sitting on a stale commit for days."""
    try:
        user = getpass.getuser()
    except Exception:
        user = "unknown"
    commit = _git("rev-parse", "--short", "HEAD") or "unknown"
    status = _git("status", "--porcelain")
    tree = "unknown" if status is None else ("dirty" if status else "clean")
    flags = " ".join(sys.argv[1:]) or "(none)"
    line = (
        f"Run started | host={socket.gethostname()} user={user} "
        f"python={platform.python_version()} pid={os.getpid()} "
        f"commit={commit} tree={tree} mode={flags} cwd={os.getcwd()}"
    )
    logger.info(line)
    print(f"[INFO] {line}")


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
                        help='Run a full pipeline iteration: snapshot, enqueue, '
                             'transform, ql, pbi, intake push (in that order). Lookup caches are NOT refreshed '
                             'unless --refresh-cache is also given.')
    group.add_argument('--snapshot', action='store_true',
                        help='Only scan the raw data folders, hash their contents and record a snapshot')
    group.add_argument('--enqueue', action='store_true',
                        help='Only diff the last two snapshots and push new/changed files to the transform queue')
    group.add_argument('--cache-sync', action='store_true',
                        help='Refresh the Mode-backed lookup caches (Falcon market cache + queue lookup CSV) '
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
    group.add_argument('--intake-push', action='store_true',
                        help='Only upload the raw files of the segment-weeks changed since the last upload '
                             'to Quality Intake (pipeline v2); also the last stage of --auto. Disabled '
                             'without INTAKE_API_TOKEN')
    parser.add_argument('--refresh-cache', action='store_true',
                        help='Only meaningful together with --auto: refresh the lookup caches at the start '
                             'of the iteration before snapshot/enqueue/transform/ql run (default: reuse the '
                             'cached data as-is). Ignored by every other flag.')

    args = parser.parse_args()

    # No stage flag given (bare `python main.py`; `--help`/`-h` is handled by argparse
    # itself, which already prints help and exits 0 before we get here): show the full
    # help and exit cleanly without running any pipeline stage.
    stage_flags = ('auto', 'snapshot', 'enqueue', 'cache_sync', 'transform', 'ql', 'pbi', 'project_sync',
                   'intake_push')
    if not any(getattr(args, flag) for flag in stage_flags):
        parser.print_help()
        sys.exit(0)

    print("QUALITY PIPELINE - Iteration Started")
    logger.info("QUALITY PIPELINE - Iteration Started")
    _run_banner(args)
    started = time.monotonic()
    mode = " ".join(sys.argv[1:])
    stage = "startup"

    # Deferred stage imports: only reached once we know a real stage flag was passed, so
    # a bare `python main.py` / `--help` never loads the masterfile. rawdata_fetch,
    # transform_rawdata and ql_sync must be bound as module globals (not locals) because
    # refresh_project_registry() (module-level function below) reaches them by name.
    global rawdata_fetch, transform_rawdata, ql_sync_module

    # Everything from here on runs under one try/except: an uncaught exception is logged
    # with its full traceback into the shared log (naming the stage) and then RE-RAISED,
    # so the exit code stays non-zero and the scheduler still sees the failure. Nothing
    # is swallowed here - this only makes the crash visible where someone can read it.
    try:
        stage = "import stage modules"
        import pipeline_lib.rawdata_fetch as rawdata_fetch
        import pipeline_lib.transform_rawdata as transform_rawdata
        import pipeline_lib.ql_sync as ql_sync_module
        from pipeline_lib.rawdata_fetch import generate_rawdata_snapshot, compare_rawdata_snapshots
        from pipeline_lib.transform_rawdata import transform_enqueued_items
        from pipeline_lib.ql_sync import ql_sync
        from pipeline_lib.intake.push import intake_push

        if args.auto:
            # Step 0 (project status sync from Mercury project_sl) is DISABLED since the
            # Mercury cutover (2026-11-16): project deprecation is manual in the masterfile.
            # `--project-sync` still runs it explicitly while Mercury remains queryable.

            # Lookup caches: refreshed only on request (--refresh-cache) or standalone
            # (--cache-sync). A normal iteration runs on the cached data - markets are frozen
            # into the parquet at transform time from whatever the Falcon cache holds now.
            # Either way the local copies are brought in line with the durable SharePoint
            # CSVs first (the runtime can be an ephemeral container): the Falcon market cache
            # (verified against its manifest) and the static Mercury objective-cache mirror
            # (project names, old-parquet fallback).
            stage = "cache sync" if args.refresh_cache else "ensure local cache"
            ensure_objective_cache()
            if args.refresh_cache:
                cache_sync()
            else:
                print(f"[INFO] Falcon market cache: {market_resolution.ensure_local_cache()}")
                print_cache_age()

            stage = "snapshot"
            generate_rawdata_snapshot()
            stage = "enqueue"
            compare_rawdata_snapshots()
            stage = "transform"
            transform_success_count = transform_enqueued_items()
            stage = "ql"
            ql_success_count = ql_sync()
            # A successful AGGREGATE transform writes its report CSVs without touching the QL
            # stage, so transform successes alone also trigger the refresh.
            stage = "pbi"
            powerbi_refresh() if ql_success_count > 0 or transform_success_count > 0 else print("Power BI refresh skipped due to no QL updates.")
            # Before the cleanup: the snapshot this stage processed last time must still be kept.
            stage = "intake push"
            intake_push()
            stage = "cleanup"
            cleanup_snapshot_queue()
        elif args.snapshot:
            stage = "snapshot"
            generate_rawdata_snapshot()
        elif args.enqueue:
            stage = "enqueue"
            compare_rawdata_snapshots()
        elif args.cache_sync:
            stage = "cache sync"
            cache_sync()
        elif args.transform:
            stage = "transform"
            transform_enqueued_items()
        elif args.ql:
            stage = "ql"
            ql_sync()
        elif args.pbi:
            stage = "pbi"
            powerbi_refresh()
        elif args.project_sync:
            stage = "project status sync"
            sync_project_statuses()
        elif args.intake_push:
            stage = "intake push"
            intake_push()
    except Exception as e:
        elapsed = time.monotonic() - started
        logger.exception(
            "Pipeline run crashed in stage '%s' (mode: %s) after %.1fs - %s: %s",
            stage, mode, elapsed, type(e).__name__, e,
        )
        print(f"[ERROR] Pipeline run crashed in stage '{stage}': {type(e).__name__}: {e}")
        try:
            e._pipeline_logged = True   # tell the excepthook not to log the same traceback twice
        except Exception:
            pass
        raise

    elapsed = time.monotonic() - started
    print("QUALITY PIPELINE - Iteration Ended")
    logger.info("QUALITY PIPELINE - Iteration Ended (%.1fs, mode: %s)", elapsed, mode)

if __name__ == "__main__":
    main()