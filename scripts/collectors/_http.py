"""Shared HTTP helpers for collectors (no secrets, bounded retries)."""
import time
import requests

USER_AGENT = "Project74-Pilot/3.8 (+public job discovery)"
DEFAULT_TIMEOUT = 20
MAX_RETRIES = 3


class CollectorError(Exception):
    pass


def request_json(method, url, session=None, sleep=time.sleep, **kwargs):
    """Request JSON with bounded retries on 429/5xx/timeouts. Raises CollectorError on failure."""
    s = session or requests
    headers = {"User-Agent": USER_AGENT, "Accept": "application/json"}
    headers.update(kwargs.pop("headers", {}) or {})
    last = None
    retries_429 = 0
    for attempt in range(MAX_RETRIES):
        try:
            resp = s.request(method, url, headers=headers, timeout=DEFAULT_TIMEOUT,
                             allow_redirects=False, **kwargs)
        except (requests.Timeout, requests.ConnectionError) as exc:
            last = f"{type(exc).__name__}"
            sleep(min(2 ** attempt, 8))
            continue
        if resp.status_code == 429:
            last = "HTTP 429"
            if retries_429 >= 1:
                raise CollectorError(last)
            retries_429 += 1
            try:
                wait = float(resp.headers.get("Retry-After", 3))
            except (TypeError, ValueError):
                wait = 3
            sleep(min(wait, 5))
            continue
        if resp.status_code >= 500:
            last = f"HTTP {resp.status_code}"
            sleep(min(2 ** attempt, 8))
            continue
        if resp.status_code != 200:
            raise CollectorError(f"HTTP {resp.status_code}")
        try:
            return resp.json()
        except ValueError as exc:
            raise CollectorError("malformed JSON") from exc
    raise CollectorError(last or "request failed")


def result(jobs, errors, incomplete):
    return {"jobs": jobs, "errors": errors, "status": "SCAN_INCOMPLETE" if incomplete else "OK"}
