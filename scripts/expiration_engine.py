"""Safe Job Expiration Engine (never deletes dedup history from `jobs`).

Rules:
1. Direct ATS (Channel B):
   - Only runs when an employer's collector returned `status == 'OK'` AND `jobs_seen >= 1`.
   - Seen jobs: reset `missed_scans = 0`, `is_expired = 0`, `expired_at = None`, `expired_reason = None`.
   - Unseen jobs of that employer: increment `missed_scans`; mark `is_expired = 1`
     (`expired_reason = 'missing_2_ats_scans'`) once `missed_scans >= 2`.
   - Never increments `missed_scans` on collector failure or 0 raw postings.
2. Active `65+` URL Liveness Check:
   - For `status IN ('open', 'on_hold') AND is_expired = 0 AND ai_score >= 65`.
   - Polite HTTP GET (5s timeout, bounded concurrency).
   - Marks `is_expired = 1` (`http_404_410` or `closed_page_text`) ONLY on HTTP 404/410
     or unambiguous closed-posting phrases.
   - Ignores 403, 429, 5xx, and timeouts so bot walls never cause false expirations.
3. Broad-Market / SerpApi TTL (Channels A & C):
   - Marks `open` broad/fallback jobs `is_expired = 1` (`stale_14d`) if `last_seen` > 14 days old.
   - Does NOT auto-hide `on_hold` jobs at 14d; flags `is_expired = 1` (`stale_21d_on_hold`) after 21 days unseen
     (or immediately if URL liveness check confirms closed).
4. Reappearance:
   - Any previously expired job seen live again automatically clears `is_expired = 0`,
     `expired_at = None`, `expired_reason = None`, `missed_scans = 0`.
"""
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import requests

CLOSED_PHRASES = (
    "this job is no longer available",
    "job is no longer available",
    "position has been filled",
    "this position has been filled",
    "job has expired",
    "this job has expired",
    "no longer accepting applications",
    "requisition has been closed",
    "posting has been closed",
    "sorry, the job you are looking for is no longer",
    "the job you are looking for could not be found",
)

_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Project74-Liveness/1.0",
    "Accept": "text/html,application/xhtml+xml;q=0.9,*/*;q=0.8",
}


def mark_reappeared_if_expired(entry):
    """Clear expiration flags if a previously expired job reappears live."""
    entry["missed_scans"] = 0
    if entry.get("is_expired"):
        entry["is_expired"] = 0
        entry["expired_at"] = None
        entry["expired_reason"] = None
        return True
    return False


def apply_direct_ats_expiration(state_jobs, health_employers, seen_keys_by_employer, now_utc):
    """Apply 2-missed-scan expiration for Channel B employers that succeeded with >= 1 raw posting."""
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    expired_keys = []
    reopened_keys = []

    for slug, info in (health_employers or {}).items():
        if slug.startswith("__"):
            continue
        if info.get("status") != "OK" or int(info.get("jobs_seen") or 0) < 1:
            # Never increment missed_scans when a collector errors or returns 0 postings
            continue
        seen_set = seen_keys_by_employer.get(slug) or set()
        for key, e in state_jobs.items():
            if e.get("company_slug") != slug:
                continue
            if (e.get("source_channel") or "channel_b_direct") != "channel_b_direct":
                continue
            if e.get("status") in ("applied", "discarded", "closed"):
                continue
            if key in seen_set:
                if mark_reappeared_if_expired(e):
                    reopened_keys.append(key)
            else:
                missed = int(e.get("missed_scans") or 0) + 1
                e["missed_scans"] = missed
                if missed >= 2 and not e.get("is_expired"):
                    e["is_expired"] = 1
                    e["expired_at"] = now_iso
                    e["expired_reason"] = "missing_2_ats_scans"
                    expired_keys.append(key)

    return {"expired": expired_keys, "reopened": reopened_keys}


def apply_broad_market_ttl(state_jobs, now_utc, open_ttl_days=14, on_hold_ttl_days=21):
    """Apply TTL expiration for Channel A & C (SerpApi / broad-market) jobs without deleting rows."""
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    expired_keys = []

    for key, e in state_jobs.items():
        if e.get("is_expired"):
            continue
        if (e.get("source_channel") or "channel_b_direct") not in ("channel_a_broad", "channel_c_fallback"):
            continue
        st = e.get("status") or "open"
        if st not in ("open", "on_hold"):
            continue
        last_seen_raw = e.get("last_seen") or e.get("first_seen")
        if not last_seen_raw:
            continue
        try:
            ls_dt = datetime.fromisoformat(str(last_seen_raw).replace("Z", "+00:00"))
        except ValueError:
            continue
        age_days = (now_utc - ls_dt).days
        if st == "open" and age_days > open_ttl_days:
            e["is_expired"] = 1
            e["expired_at"] = now_iso
            e["expired_reason"] = f"stale_{open_ttl_days}d"
            expired_keys.append(key)
        elif st == "on_hold" and age_days > on_hold_ttl_days:
            e["is_expired"] = 1
            e["expired_at"] = now_iso
            e["expired_reason"] = f"stale_{on_hold_ttl_days}d_on_hold"
            expired_keys.append(key)

    return expired_keys


def check_single_url_liveness(url, session=None, timeout=5):
    """Check one apply URL politely. Returns `(is_closed, reason_or_None)`.

    ONLY returns True on HTTP 404/410 or clear closed-posting text.
    Ignores 403, 429, 5xx, and timeouts so bot walls never cause false expirations.
    """
    if not url or not str(url).lower().startswith("https://"):
        return False, None
    sess = session or requests.Session()
    try:
        r = sess.get(url, headers=_HEADERS, timeout=timeout, allow_redirects=True)
    except requests.RequestException:
        return False, None  # Ignore timeouts / network errors

    if r.status_code in (404, 410):
        return True, "http_404_410"
    if r.status_code in (401, 403, 429) or r.status_code >= 500:
        return False, None  # Ignore bot walls & transient server errors
    if r.status_code == 200:
        low_body = (r.text or "")[:25000].lower()
        for phrase in CLOSED_PHRASES:
            if phrase in low_body:
                return True, "closed_page_text"
    return False, None


def run_65_plus_url_liveness(state_jobs, now_utc, session=None, max_workers=4, timeout=5):
    """Run polite bounded-concurrency URL liveness checks on active (`open`/`on_hold`) `65+` jobs."""
    now_iso = now_utc.strftime("%Y-%m-%dT%H:%M:%SZ")
    targets = [
        (k, e) for k, e in state_jobs.items()
        if (e.get("status") or "open") in ("open", "on_hold")
        and not e.get("is_expired")
        and e.get("ai_score") is not None
        and float(e["ai_score"]) >= 65.0
        and e.get("apply_url")
    ]
    if not targets:
        return {"checked": 0, "expired": []}

    def _probe(item):
        key, entry = item
        closed, reason = check_single_url_liveness(entry.get("apply_url"), session=session, timeout=timeout)
        return key, entry, closed, reason

    if len(targets) > 1 and session is None:
        with ThreadPoolExecutor(max_workers=min(max_workers, len(targets))) as pool:
            results = list(pool.map(_probe, targets))
    else:
        results = [_probe(t) for t in targets]

    expired = []
    for key, entry, closed, reason in results:
        if closed and reason:
            entry["is_expired"] = 1
            entry["expired_at"] = now_iso
            entry["expired_reason"] = reason
            expired.append({"canonical_key": key, "reason": reason})

    return {"checked": len(targets), "expired": expired}
