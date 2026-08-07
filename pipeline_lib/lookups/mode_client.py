"""Minimal Mode Analytics REST client: patch a SQL query into a report, run it,
download the result as a DataFrame.

THE single Mode implementation for the whole pipeline: queue_lookup.py,
project_lookup.py and objective_cache.py are thin users. One report
(MODE_REPORT_TOKEN) and one set of credentials (MODE_USERNAME/MODE_PASSWORD),
all from .env; callers pick their query slot via query_index.

Environment variables (read from .env, or the legacy folderpath.env.local as fallback):
  MODE_USERNAME, MODE_PASSWORD
Optional:
  MODE_WORKSPACE  (default: 'crowdflower')
  MODE_HOST       (default: 'https://app.mode.com')
"""
from __future__ import annotations

import io
import logging
import os
import time
from pathlib import Path

import pandas as pd
import requests
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent
# Both files are loaded without override so whichever is already in the environment wins.
load_dotenv(_REPO_ROOT / ".env", override=False)
load_dotenv(_REPO_ROOT / "folderpath.env.local", override=False)

_POLL_INTERVAL = 5    # seconds between run-status checks
_POLL_TIMEOUT = 300   # seconds before giving up on a Mode run


def _host() -> str:
    return os.getenv("MODE_HOST", "https://app.mode.com")


def _workspace() -> str:
    return os.getenv("MODE_WORKSPACE", "crowdflower")


def _auth() -> tuple[str, str]:
    return (os.getenv("MODE_USERNAME", ""), os.getenv("MODE_PASSWORD", ""))


class ModeQueryError(RuntimeError):
    """Raised when a Mode query cannot be run or does not complete successfully."""


class ModeClient:
    """Runs ad-hoc SQL through an existing Mode report.

    Mode has no "run this SQL" endpoint: the only way in is to overwrite one of a
    report's queries and trigger the report. Triggering runs *every* query in the
    report, so `query_index` lets callers that own a multi-query report keep their
    statements in separate slots instead of overwriting each other.
    """

    def __init__(self, report_token: str, label: str = "mode"):
        self.report_token = report_token
        self.label = label

    # ── HTTP plumbing ───────────────────────────────────────────────────────

    def _list_query_tokens(self) -> list[str]:
        url = f"{_host()}/api/{_workspace()}/reports/{self.report_token}/queries"
        resp = requests.get(url, auth=_auth(), timeout=30)
        resp.raise_for_status()
        return [q["token"] for q in resp.json()["_embedded"]["queries"] if q.get("token")]

    def _patch_query(self, query_token: str, sql: str) -> None:
        url = f"{_host()}/api/{_workspace()}/reports/{self.report_token}/queries/{query_token}"
        resp = requests.patch(
            url,
            auth=_auth(),
            json={"query": {"raw_query": sql}},
            headers={"Content-Type": "application/json"},
            timeout=30,
        )
        resp.raise_for_status()
        logger.info("[%s] patched query token=%s (report=%s)", self.label, query_token, self.report_token)

    def _trigger_run(self) -> str:
        url = f"{_host()}/api/{_workspace()}/reports/{self.report_token}/runs"
        resp = requests.post(url, auth=_auth(), json={"parameters": {}}, timeout=30)
        resp.raise_for_status()
        run_token = resp.json()["token"]
        logger.info("[%s] mode run started: %s", self.label, run_token)
        return run_token

    def _fetch_query_runs(self, run_token: str) -> list[dict]:
        url = f"{_host()}/api/{_workspace()}/reports/{self.report_token}/runs/{run_token}/query_runs"
        resp = requests.get(url, auth=_auth(), timeout=30)
        resp.raise_for_status()
        return resp.json()["_embedded"]["query_runs"]

    def _poll_until_complete(self, run_token: str, query_token: str, t0: float) -> dict:
        """Poll the individual query_run state, not the report-level run state.

        The report run only turns 'succeeded' once every query in it finishes,
        including queries unrelated to ours. Each query_run carries its own state.
        """
        deadline = time.time() + _POLL_TIMEOUT
        while time.time() < deadline:
            query_runs = self._fetch_query_runs(run_token)
            matched = next((qr for qr in query_runs if qr.get("query_token") == query_token), None)
            state = matched.get("state", "<not found>") if matched is not None else "<no query_run yet>"
            logger.debug("[%s] %5.1fs query_run state = %s", self.label, time.time() - t0, state)
            if matched is not None:
                if state == "succeeded":
                    return matched
                if state in ("failed", "cancelled"):
                    raise ModeQueryError(
                        f"query run ended with state '{state}': {matched.get('error_message')}"
                    )
            time.sleep(_POLL_INTERVAL)
        raise ModeQueryError(f"query run did not complete within {_POLL_TIMEOUT}s")

    def _download_csv(self, csv_path: str) -> pd.DataFrame:
        resp = requests.get(f"{_host()}{csv_path}/content.csv", auth=_auth(), timeout=60)
        resp.raise_for_status()
        df = pd.read_csv(io.BytesIO(resp.content), dtype=str)
        df.columns = df.columns.str.strip().str.lower()
        return df

    # ── Public API ──────────────────────────────────────────────────────────

    def run_sql(self, sql: str, query_index: int = 0) -> pd.DataFrame:
        """Run `sql` and return the result. Raises ModeQueryError on any failure."""
        if not self.report_token:
            raise ModeQueryError("no Mode report token configured")
        if not all(_auth()):
            raise ModeQueryError("MODE_USERNAME / MODE_PASSWORD are not set in the environment")

        t0 = time.time()
        try:
            tokens = self._list_query_tokens()
            if not tokens:
                raise ModeQueryError(f"no queries found in Mode report {self.report_token}")
            if query_index >= len(tokens):
                logger.warning(
                    "[%s] report has %d query slot(s), requested index %d - falling back to slot 0",
                    self.label, len(tokens), query_index,
                )
                query_index = 0
            query_token = tokens[query_index]

            self._patch_query(query_token, sql)
            run_token = self._trigger_run()
            matched = self._poll_until_complete(run_token, query_token, t0)
            df = self._download_csv(matched["_links"]["result"]["href"])
            logger.info("[%s] %5.1fs downloaded %d rows", self.label, time.time() - t0, len(df))
            return df
        except ModeQueryError:
            raise
        except Exception as exc:
            raise ModeQueryError(f"mode request failed: {exc!r}") from exc
