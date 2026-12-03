"""Upload the raw files v1 picks up to Quality Intake (pipeline v2), until the v2 cutover
(v2 ADRs 0050 and 0053). Best effort: it never fails the v1 run.

Incremental, like the rest of v1: the segment-weeks whose folder changed between the snapshot
this stage processed last time and the current one, plus those an earlier run left pending
(network error, Intake down, time budget). On its first run the base is the previous snapshot,
so only the data v1 picks up from then on reaches Intake; nothing is sent for the past.

Per segment-week, the files that Intake doesn't hold under the same name and size are zipped
(max compression) and sent in one call as `source=legacy`: no held preview, and the week runs
right away even if some of its files fail v2's validation (they stay `ignored` with their
reason). v1 sends what it found, not what it would use: v2's checks must stand on their own.
Left out: v1's own artifacts, `notused` files, hidden/system files, subfolders, and what the
API refuses outright (a member it refuses gets the whole zip refused). Deletions are never
propagated. A week holding files uploaded by hand through Intake is left alone.

Tracking (in Pipeline_State/queues):
- `intake_push_attempts.csv`, one row per segment-week handled per run (outcome, reason, HTTP
  status and detail, files sent and left out, the week's run state);
- `intake_push_files.csv`, one row per uploaded file, refreshed at each run from the week
  status until the file reaches a final state in v2 (transformed, ignored, failed, ...);
- `intake_push_state.json`, the last processed snapshot and the pending segment-weeks.
"""

import json
import logging
import os
import re
import tempfile
import time
import uuid
import zipfile
from datetime import datetime, timedelta

import pandas as pd

from .. import config as cfg
from .. import pipeline_utils as pu
from ..queues import FileLock, _defuse_csv_formula
from .client import IntakeClient, IntakeError


logger = logging.getLogger(__name__)

MAPPING_FILE_PATH = os.path.join(os.path.dirname(__file__), "legacy_segment_ids.csv")

V1_ARTIFACT_MARKERS = ("_report_", "_market-resolution_", "_po-resolution_")
SYSTEM_FILES = {"desktop.ini", "thumbs.db", ".ds_store"}
TABULAR_EXTENSIONS = (".csv", ".xls", ".xlsx")
# Intake's limits (api_intake._check_filename, INTAKE_MAX_UPLOAD_MB, MAX_ARCHIVE_MEMBERS), kept under.
MAX_FILENAME_CHARS = 200
FORBIDDEN_FILENAME_CHARS = set('/\\:*?"<>|')
MAX_ZIP_BYTES_UNZIPPED = 400 * 1024 * 1024
MAX_ZIP_MEMBERS = 400

FINAL_FILE_STATES = {"transformed", "ignored", "failed", "side_input", "retired"}
TRACKING_DAYS = 30

ATTEMPT_COLUMNS = [
    "timestamp", "attempt_id", "snapshot_id", "v1_project_id", "segment_id", "week", "part", "outcome",
    "reason", "http_status", "detail", "files_sent", "bytes_unzipped", "bytes_zip", "raw_file_ids",
    "files_left_out", "excluded", "run", "run_blocked_by", "week_state",
]
FILE_COLUMNS = [
    "uploaded_at", "attempt_id", "v1_project_id", "segment_id", "week", "filename", "size_bytes",
    "raw_file_id", "source", "role", "inspection_error", "state", "ignored_reason", "preview", "job_id",
    "job_status", "error_code", "error_message", "anomalies", "ql_state", "week_state", "checked_at",
    "final", "note",
]


def _now():
    return datetime.now().strftime("%Y-%m-%d %H:%M:%S")


def _json(value):
    return json.dumps(value, ensure_ascii=False, default=str) if value not in (None, "", [], {}) else ""


def _cell(value):
    return _defuse_csv_formula("" if value is None else str(value))


# STATE AND LEDGERS

def _load_state():
    if not os.path.exists(cfg.INTAKE_PUSH_STATE_FILE_PATH):
        return {"last_snapshot_id": None, "pending": []}
    with open(cfg.INTAKE_PUSH_STATE_FILE_PATH, encoding="utf-8") as f:
        return json.load(f)


def _save_state(state):
    state["updated_at"] = _now()
    tmp = f"{cfg.INTAKE_PUSH_STATE_FILE_PATH}.tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, indent=2)
    os.replace(tmp, cfg.INTAKE_PUSH_STATE_FILE_PATH)


def _append_attempt(row):
    lock = FileLock(cfg.INTAKE_PUSH_ATTEMPTS_FILE_PATH)
    lock.acquire()
    try:
        exists = os.path.exists(cfg.INTAKE_PUSH_ATTEMPTS_FILE_PATH)
        full = {c: _cell(row.get(c)) for c in ATTEMPT_COLUMNS}
        pd.DataFrame([full], columns=ATTEMPT_COLUMNS).to_csv(
            cfg.INTAKE_PUSH_ATTEMPTS_FILE_PATH, mode="a", header=not exists, index=False)
    finally:
        lock.release()


def _read_files_ledger():
    if not os.path.exists(cfg.INTAKE_PUSH_FILES_FILE_PATH):
        return pd.DataFrame(columns=FILE_COLUMNS)
    df = pd.read_csv(cfg.INTAKE_PUSH_FILES_FILE_PATH, dtype=str, keep_default_na=False)
    return df.reindex(columns=FILE_COLUMNS, fill_value="")


def _write_files_ledger(df):
    tmp = f"{cfg.INTAKE_PUSH_FILES_FILE_PATH}.tmp"
    df[FILE_COLUMNS].map(_cell).to_csv(tmp, index=False)
    os.replace(tmp, cfg.INTAKE_PUSH_FILES_FILE_PATH)


def _add_uploaded_files(rows):
    lock = FileLock(cfg.INTAKE_PUSH_FILES_FILE_PATH)
    lock.acquire()
    try:
        df = _read_files_ledger()
        new = pd.DataFrame(rows, columns=FILE_COLUMNS).fillna("").astype(str)
        _write_files_ledger(pd.concat([df, new], ignore_index=True))
    finally:
        lock.release()


def _load_mapping():
    df = pd.read_csv(MAPPING_FILE_PATH, dtype=str)
    return dict(zip(df["legacy_segment_id"].str.strip(), df["segment_id"].str.strip()))


# WHAT CHANGED

def _changed_weeks(last_processed_id):
    """(v1 project id, week 'YYYY-MM-DD') whose folder hash changed since the base snapshot, and
    the current snapshot id. Base: the snapshot processed last time if still kept, else the
    previous one (first run, or more than the kept snapshots elapsed since)."""
    path = cfg.SNAPSHOT_FILE_PATH
    if not os.path.exists(path):
        return set(), None
    lock = FileLock(path)
    lock.acquire()
    try:
        df = pd.read_csv(path, dtype=str, keep_default_na=False,
                         usecols=["snapshot_id", "project_id", "data_week", "folder_hash"])
    finally:
        lock.release()
    df["snapshot_id"] = pd.to_numeric(df["snapshot_id"], errors="coerce")
    ids = sorted(int(i) for i in df["snapshot_id"].dropna().unique())
    if not ids:
        return set(), None
    current_id = ids[-1]
    if last_processed_id is not None and last_processed_id >= current_id:
        return set(), current_id
    if last_processed_id in ids:
        base_id = last_processed_id
    else:
        if last_processed_id is not None:
            logger.warning(f"Intake push: snapshot {last_processed_id} (processed last time) is no longer kept: "
                           f"diffing against the previous snapshot; changes in between may not be sent")
        base_id = ids[-2] if len(ids) > 1 else None
    if base_id is None:
        return set(), current_id

    def frame(sid):
        f = df[df["snapshot_id"] == sid].copy()
        f["data_week"] = pd.to_datetime(f["data_week"], errors="coerce").dt.strftime("%Y-%m-%d")
        return f.dropna(subset=["data_week"]).set_index(["project_id", "data_week"])["folder_hash"]

    base, current = frame(base_id), frame(current_id)
    base = base[~base.index.duplicated(keep="last")]
    current = current[~current.index.duplicated(keep="last")]
    changed = current[current.ne(base.reindex(current.index))]
    logger.info(f"Intake push: snapshots {base_id} -> {current_id}, {len(changed)} segment-week(s) changed")
    return set(changed.index), current_id


def _intake_weeks(keys):
    earliest = cfg.INTAKE_EARLIEST_WEEK
    latest = pu.get_friday_of_week(pd.Timestamp.today().normalize()).strftime("%Y-%m-%d")
    return {k for k in keys if earliest <= k[1] <= latest}


# WHAT TO SEND

def _api_name_problem(name):
    if len(name) > MAX_FILENAME_CHARS:
        return "filename_too_long"
    if any(ch in FORBIDDEN_FILENAME_CHARS or ord(ch) < 32 for ch in name):
        return "filename_invalid_characters"
    return None


def _local_files(folder):
    """The week folder's files Intake may receive, as {name: (path, size)}, and the counts of what
    is left out silently (v1 artifacts, notused, hidden/system files, subfolders)."""
    files, excluded = {}, {}

    def drop(kind):
        excluded[kind] = excluded.get(kind, 0) + 1

    with os.scandir(folder) as entries:
        for entry in entries:
            name = entry.name
            if not entry.is_file():
                drop("subfolder")
            elif name.startswith((".", "~$")) or name.lower() in SYSTEM_FILES:
                drop("hidden_or_system")
            elif any(marker in name for marker in V1_ARTIFACT_MARKERS):
                drop("v1_artifact")
            elif "notused" in name.lower():
                drop("notused")
            else:
                files[name] = (entry.path, entry.stat().st_size)
    return files, excluded


def _batches(items):
    batch, size = [], 0
    for item in sorted(items, key=lambda i: i[0]):
        if batch and (len(batch) >= MAX_ZIP_MEMBERS or size + item[2] > MAX_ZIP_BYTES_UNZIPPED):
            yield batch
            batch, size = [], 0
        batch.append(item)
        size += item[2]
    if batch:
        yield batch


def _build_zip(batch, zip_path):
    with zipfile.ZipFile(zip_path, "w", compression=zipfile.ZIP_DEFLATED, compresslevel=9) as zf:
        for name, path, _ in batch:
            zf.write(path, arcname=name)
    return os.path.getsize(zip_path)


# ONE SEGMENT-WEEK

class _Abort(Exception):
    """Intake can't be used for the rest of this run (credentials, network)."""


def _push_week(client, ctx, project_id, week):
    """Handle one segment-week. Returns True if it must be retried by a later run."""
    base = {"snapshot_id": ctx["snapshot_id"], "v1_project_id": project_id, "week": week}

    def record(outcome, reason="", **extra):
        attempt_id = uuid.uuid4().hex[:12]
        _append_attempt({"timestamp": _now(), "attempt_id": attempt_id, **base,
                         "outcome": outcome, "reason": reason, **extra})
        ctx["outcomes"][outcome] = ctx["outcomes"].get(outcome, 0) + 1
        return attempt_id

    segment_id = ctx["mapping"].get(project_id)
    if segment_id is None:
        record("skipped", "unmapped_segment")
        logger.warning(f"Intake push: {project_id} has no QPL segment id in {os.path.basename(MAPPING_FILE_PATH)}")
        return False
    base["segment_id"] = segment_id
    if segment_id not in ctx["segments"]:
        record("skipped", "segment_not_in_intake")
        return False
    folder = pu.get_week_folder(week, project_id, cfg.RAWDATA_ROOT_PATH)
    if not folder["exists"]:
        record("skipped", "folder_missing")
        return False

    try:
        local, excluded = _local_files(folder["path"])
    except OSError as e:
        record("error", "local_read_error", detail=str(e))
        return True
    excluded_json = _json(excluded)

    try:
        status = client.week(segment_id, week)
    except IntakeError as e:
        return _intake_failure(e, record, excluded=excluded_json)

    if status.get("declaration"):
        record("skipped", "declared_no_data", excluded=excluded_json, week_state=status.get("state"))
        return False
    team = sorted(f["filename"] for f in status["files"]
                  if f.get("source") == "intake" and str(f["raw_file_id"]) not in ctx["own_raw_file_ids"])
    if team:
        record("skipped", "team_upload", detail=f"uploaded through Intake: {', '.join(team)}",
               excluded=excluded_json, week_state=status.get("state"))
        return False

    enrichment = set((status.get("expectations") or {}).get("enrichment_files") or [])
    in_intake = {f["filename"]: f.get("size_bytes") for f in status["files"]}
    to_send, left_out = [], []
    for name, (path, size) in local.items():
        problem = _api_name_problem(name)
        if problem is None and not name.lower().endswith(TABULAR_EXTENSIONS) and name not in enrichment:
            problem = "unsupported_extension"
        if problem:
            left_out.append({"filename": name, "reason": problem})
        elif in_intake.get(name) != size:
            to_send.append((name, path, size))
    left_out_json = _json(sorted(left_out, key=lambda f: f["filename"]))
    if not to_send:
        record("nothing_to_send", files_left_out=left_out_json, excluded=excluded_json,
               week_state=status.get("state"))
        return False

    batches = list(_batches(to_send))
    for part, batch in enumerate(batches, start=1):
        run = part == len(batches)
        attempt = {"part": f"{part}/{len(batches)}", "run": run, "files_sent": _json([b[0] for b in batch]),
                   "bytes_unzipped": sum(b[2] for b in batch), "files_left_out": left_out_json,
                   "excluded": excluded_json}
        zip_name = f"{segment_id}_{week}_{part}.zip"
        with tempfile.TemporaryDirectory(prefix="intake-push-") as tmp:
            zip_path = os.path.join(tmp, zip_name)
            try:
                attempt["bytes_zip"] = _build_zip(batch, zip_path)
                response = client.upload_zip(segment_id, week, zip_path, zip_name, run)
            except OSError as e:
                record("error", "local_read_error", detail=str(e), **attempt)
                return True
            except IntakeError as e:
                return _intake_failure(e, record, **attempt)

        uploaded = response.get("uploaded") or []
        week_status = response.get("week") or {}
        attempt_id = record("uploaded", raw_file_ids=_json([u["raw_file_id"] for u in uploaded]),
                            run_blocked_by=_json((week_status.get("run") or {}).get("blocked_by")),
                            week_state=week_status.get("state"), **attempt)
        now = _now()
        _add_uploaded_files([{
            "uploaded_at": now, "attempt_id": attempt_id, "v1_project_id": project_id, "segment_id": segment_id,
            "week": week, "filename": u["filename"], "size_bytes": u.get("size_bytes"),
            "raw_file_id": u["raw_file_id"], "inspection_error": u.get("inspection_error") or "",
            "final": "false",
        } for u in uploaded])
        sent_ids = {str(u["raw_file_id"]) for u in uploaded}
        ctx["own_raw_file_ids"].update(sent_ids)
        ctx["files_sent"] += len(uploaded)
        sources = {f.get("source") for f in week_status.get("files", []) if str(f["raw_file_id"]) in sent_ids}
        if sources - {"legacy"} and not ctx["warned_source"]:
            ctx["warned_source"] = True
            logger.warning(f"Intake push: Intake stored the files as source {sorted(sources)}, not 'legacy': "
                           f"it doesn't support source=legacy yet (v2 ADR 0053), so their preview may be "
                           f"held and an invalid file blocks the week's run")
    logger.info(f"Intake push: {project_id} -> {segment_id} {week}: {len(to_send)} file(s) sent "
                f"in {len(batches)} zip(s)")
    return False


def _intake_failure(error, record, **attempt):
    """Record an Intake error; True (retry later) unless Intake refused the content itself."""
    if error.status == 401:
        record("error", "unauthorized", http_status=401, detail=_json(error.detail), **attempt)
        raise _Abort(f"Intake refused the API token (401): {error.detail}")
    if error.status is None:
        record("error", "network_error", detail=str(error.detail), **attempt)
        raise _Abort(f"Intake unreachable: {error.detail}")
    outcome = "refused" if error.is_refusal else "error"
    record(outcome, error.detail_code or f"http_{error.status}", http_status=error.status,
           detail=_json(error.detail), **attempt)
    logger.warning(f"Intake push: {error}")
    return not error.is_refusal


# TRACKING

def _job_fields(job):
    if not job:
        return {}
    return {"job_id": job.get("job_id"), "job_status": job.get("status"), "error_code": job.get("error_code"),
            "error_message": job.get("error_message"),
            "anomalies": _json([a.get("code") for a in job.get("preview_anomalies") or []])}


def _track(client, deadline):
    """Refresh the v2 state of the uploaded files not final yet, one GET per segment-week."""
    lock = FileLock(cfg.INTAKE_PUSH_FILES_FILE_PATH)
    lock.acquire()
    try:
        df = _read_files_ledger()
        open_rows = df[df["final"] != "true"]
        updated = 0
        for (segment_id, week), group in open_rows.groupby(["segment_id", "week"]):
            if time.monotonic() > deadline:
                break
            try:
                status = client.week(segment_id, week)
            except IntakeError as e:
                if e.status == 404:
                    df.loc[group.index, ["state", "final", "note"]] = ["segment_not_in_intake", "true", str(e.detail)]
                    continue
                if e.status in (None, 401):
                    break
                logger.warning(f"Intake push tracking: {e}")
                continue
            current = {str(f["raw_file_id"]): f for f in status["files"]}
            closed = {str(h["raw_file_id"]): h for h in status.get("history") or []}
            week_job = status.get("week_job")
            ql_state = (status.get("ql") or {}).get("state")
            now = _now()
            for idx, row in group.iterrows():
                fields = {"checked_at": now, "week_state": status.get("state"), "ql_state": ql_state}
                f = current.get(row["raw_file_id"])
                if f is not None:
                    fields.update({
                        "source": f.get("source"), "role": f.get("role"), "state": f.get("state"),
                        "ignored_reason": f.get("ignored_reason"),
                        "inspection_error": (f.get("inspection") or {}).get("error"),
                        "preview": (f.get("preview") or {}).get("state"),
                        **_job_fields(f.get("job") or (week_job if f.get("role") == "data" else None)),
                    })
                    final = f.get("state") in FINAL_FILE_STATES and ql_state not in ("pending", "building")
                elif row["raw_file_id"] in closed:
                    fields.update({"state": closed[row["raw_file_id"]]["status"],
                                   "note": f"closed by {closed[row['raw_file_id']].get('closed_by') or ''}".strip()})
                    final = True
                else:
                    fields["note"] = "not in the week status"
                    final = True
                uploaded = pd.to_datetime(row["uploaded_at"], errors="coerce")
                if not final and pd.notna(uploaded) and datetime.now() - uploaded > timedelta(days=TRACKING_DAYS):
                    fields["note"] = f"tracking stopped after {TRACKING_DAYS} days"
                    final = True
                fields["final"] = "true" if final else "false"
                for k, v in fields.items():
                    df.at[idx, k] = "" if v is None else str(v)
            updated += len(group)
        if updated:
            _write_files_ledger(df)
        return updated
    finally:
        lock.release()


# STAGE

def intake_push():
    """The stage. Never raises: failures are logged and tracked, the segment-week stays pending."""
    if not cfg.INTAKE_API_TOKEN:
        logger.info("Intake push disabled (INTAKE_API_TOKEN not set)")
        return {"enabled": False}
    started = time.monotonic()
    deadline = started + cfg.INTAKE_PUSH_MAX_SECONDS
    summary = {"enabled": True, "weeks": 0, "files_sent": 0, "outcomes": {}, "pending": 0}
    try:
        state = _load_state()
        changed, current_id = _changed_weeks(state.get("last_snapshot_id"))
        pending = {(p["project_id"], p["week"]) for p in state.get("pending", [])}
        work = sorted(_intake_weeks(changed) | pending)
        if current_id is not None:
            state["last_snapshot_id"] = current_id
        since = {(p["project_id"], p["week"]): p.get("since") for p in state.get("pending", [])}

        def save(still_pending):
            state["pending"] = [{"project_id": p, "week": w, "since": since.get((p, w)) or _now()}
                                for p, w in sorted(still_pending)]
            _save_state(state)

        save(set(work))
        ledger = _read_files_ledger()
        if not work and (ledger["final"] == "true").all():
            logger.info("Intake push: nothing changed, no uploaded file to follow up")
            print("[INFO] Intake push: nothing changed, no uploaded file to follow up")
            return summary

        client = IntakeClient(cfg.INTAKE_API_BASE_URL, cfg.INTAKE_API_TOKEN)
        remaining = set(work)
        try:
            me = client.me()
            if not me.get("is_admin"):
                logger.warning(f"Intake push: {me.get('email')} is not an Intake admin: source=legacy uploads "
                               f"will be refused")
            segments = {s["segment_id"] for p in client.projects() for s in p.get("segments") or []}
            ctx = {"snapshot_id": current_id, "mapping": _load_mapping(), "segments": segments,
                   "own_raw_file_ids": set(ledger["raw_file_id"]), "outcomes": summary["outcomes"],
                   "files_sent": 0, "warned_source": False}
            for project_id, week in work:
                if time.monotonic() > deadline:
                    logger.warning(f"Intake push: time budget ({cfg.INTAKE_PUSH_MAX_SECONDS}s) exhausted, "
                                   f"{len(remaining)} segment-week(s) left for the next run")
                    break
                summary["weeks"] += 1
                if not _push_week(client, ctx, project_id, week):
                    remaining.discard((project_id, week))
                    save(remaining)
            summary["files_sent"] = ctx["files_sent"]
            summary["tracked"] = _track(client, deadline + 300)
        except (_Abort, IntakeError) as e:
            logger.error(f"Intake push stopped: {e}")
            print(f"[ERROR] Intake push stopped: {e}")
        save(remaining)
        summary["pending"] = len(remaining)
        summary["requests"] = client.requests_made
        logger.info(f"Intake push done in {time.monotonic() - started:.0f}s: {summary}")
        print(f"[INFO] Intake push: {summary['weeks']} segment-week(s), {summary['files_sent']} file(s) sent, "
              f"outcomes {summary['outcomes']}, {summary['pending']} pending "
              f"(details: {os.path.basename(cfg.INTAKE_PUSH_ATTEMPTS_FILE_PATH)})")
    except Exception as e:
        logger.exception("Intake push failed")
        print(f"[ERROR] Intake push failed: {type(e).__name__}: {e} (traceback in pipeline.log)")
    return summary
