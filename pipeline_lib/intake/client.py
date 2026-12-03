"""Quality Intake (pipeline v2) API client for the raw-file upload stage (`push.py`).

One `requests.Session` with the personal API token as Bearer, paced under Intake's limit
(120 requests a minute per token and API task). A GET is retried on 429, 5xx and network
errors. An upload is retried only on 429 and on a connect timeout, the two cases where
nothing was stored: after any other failure of a POST the files may or may not be in
Intake, and the next run reconciles against the week status instead of blindly re-sending.
"""

import time

import requests


MIN_INTERVAL_SECONDS = 0.6
BACKOFF_SECONDS = (5, 15, 45)
GET_TIMEOUT = (10, 60)
UPLOAD_TIMEOUT = (10, 900)


class IntakeError(Exception):
    def __init__(self, status, detail, method, path):
        self.status = status
        self.detail = detail
        where = status if status is not None else "network error"
        super().__init__(f"{method} {path}: {where}: {detail}")

    @property
    def is_refusal(self):
        """Intake answered and refused the request: sending the same content again won't help."""
        return self.status is not None and 400 <= self.status < 500 and self.status not in (401, 408, 429)

    @property
    def detail_code(self):
        return self.detail.get("code") if isinstance(self.detail, dict) else None


def _detail(response):
    try:
        body = response.json()
    except ValueError:
        return response.text[:500]
    return body.get("detail", body) if isinstance(body, dict) else body


def _retry_after(response, attempt):
    try:
        return max(1, min(int(response.headers.get("Retry-After", "")), 120))
    except ValueError:
        return BACKOFF_SECONDS[attempt]


class IntakeClient:
    def __init__(self, base_url, token):
        self.base_url = base_url
        self.session = requests.Session()
        self.session.headers["Authorization"] = f"Bearer {token}"
        self.session.headers["User-Agent"] = "quality-pipeline-v1/intake-push"
        self.requests_made = 0
        self._last_request = 0.0

    def _pace(self):
        wait = self._last_request + MIN_INTERVAL_SECONDS - time.monotonic()
        if wait > 0:
            time.sleep(wait)
        self._last_request = time.monotonic()
        self.requests_made += 1

    def _request(self, method, path, idempotent, timeout, open_files=None, **kwargs):
        url = self.base_url + path
        for attempt in range(len(BACKOFF_SECONDS) + 1):
            last = attempt == len(BACKOFF_SECONDS)
            self._pace()
            handles = open_files() if open_files else None
            try:
                response = self.session.request(method, url, timeout=timeout, files=handles, **kwargs)
            except requests.exceptions.ConnectTimeout as e:
                if last:
                    raise IntakeError(None, str(e), method, path) from e
                time.sleep(BACKOFF_SECONDS[attempt])
                continue
            except requests.RequestException as e:
                if not idempotent or last:
                    raise IntakeError(None, str(e), method, path) from e
                time.sleep(BACKOFF_SECONDS[attempt])
                continue
            finally:
                for _, (_, fh, _) in handles or []:
                    fh.close()

            retryable = response.status_code == 429 or (idempotent and response.status_code >= 500)
            if retryable and not last:
                time.sleep(_retry_after(response, attempt))
                continue
            if response.status_code >= 400:
                raise IntakeError(response.status_code, _detail(response), method, path)
            return response.json() if response.content else None

    def get(self, path, **params):
        return self._request("GET", path, idempotent=True, timeout=GET_TIMEOUT, params=params or None)

    def me(self):
        return self.get("/me")

    def projects(self):
        return self.get("/projects")

    def week(self, segment_id, week):
        return self.get(f"/weeks/{segment_id}/{week}")

    def upload_zip(self, segment_id, week, zip_path, zip_name, run):
        """POST one zip (unpacked by Intake) as source=legacy: no held preview, and with
        `run` the week runs right away despite invalid files (v2 ADR 0053)."""
        def open_files():
            return [("files", (zip_name, open(zip_path, "rb"), "application/zip"))]

        return self._request(
            "POST", f"/weeks/{segment_id}/{week}/files", idempotent=False, timeout=UPLOAD_TIMEOUT,
            open_files=open_files, params={"source": "legacy", "run": "true" if run else "false"},
        )
