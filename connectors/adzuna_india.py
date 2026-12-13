"""P1 — Independent Two-Stage Adzuna India Collector.

Design:
- Independent configurable schedule slots (2-3 runs/day) separate from direct ATS polling.
- Configurable max HTTP requests per run and per day (never hardcoding account quota).
- Bounded pagination, bounded retries, explicit request timeouts, and exact HTTP request
  accounting (`primary_requests`, `pagination_requests`, `retry_requests`, `total_http_requests`).
- Response fingerprinting skips redundant downstream processing without skipping scheduled fetches
  and never deletes/hides previously discovered vacancies on failure or omission.
- Stage 1: 6-8 targeted Bengaluru / South India / India-Remote Business Analyst queries.
- Stage 2: Local canonical/alias matching against the 320-employer registry:
    - exact registry match   -> `channel_c_fallback`
    - outside registry       -> `channel_a_broad`
    - ambiguous match        -> flagged for manual review
- Deduplicates by `source + source_job_id` and verified `req_id` first (never merging distinct req IDs),
  preserving both original Adzuna URL and any verified direct employer URL.
"""
from datetime import datetime, timezone
import hashlib
import html as _html
import json
import os
import re
import time
from urllib.parse import urlsplit

import requests

from connectors.feed_fallback import employer_name_matches

_HEADERS = {
    "User-Agent": "Project74-AdzunaCollector/1.0",
    "Accept": "application/json",
}

DEFAULT_ADZUNA_QUERIES = (
    ("Business Analyst", "Bengaluru"),
    ("Business Analyst", "Hyderabad"),
    ("Business Analyst", "Chennai"),
    ("Business Analyst", "India"),
    ("Process Improvement Analyst", "Bengaluru"),
    ("Operations Analyst", "Bengaluru"),
    ("Functional Analyst", "Bengaluru"),
)

# Verified brand aliases mapping normalized Adzuna company names -> canonical employer slug
VERIFIED_COMPANY_ALIASES = {
    "tcs": "tata_consultancy_services",
    "tata consultancy services": "tata_consultancy_services",
    "jpmorgan chase": "jpmorganchase",
    "jp morgan": "jpmorganchase",
    "j.p. morgan": "jpmorganchase",
    "fractal analytics": "fractal",
    "ey": "ernst_young",
    "ey gds": "ernst_young",
    "pwc": "pwc_india",
    "hcl technologies": "hcltech",
    "hcl tech": "hcltech",
    "l&t": "larsen_toubro",
    "ltimindtree": "ltimindtree",
    "bofa": "bank_of_america",
    "citibank": "citi",
    "ge aerospace": "ge_aerospace",
}

_TRUNCATION_HINTS = ("...", "…", "read more", "click to view", "full job description")


def _strip_html(raw):
    if not raw:
        return ""
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", str(raw)))).strip()


def _slugify(name):
    s = re.sub(r"[^a-z0-9]+", "_", (name or "unknown").lower()).strip("_")
    return s or "unknown"


def should_run_adzuna_slot(now_utc=None, force=False):
    """Return True if Adzuna should run on this UTC hour slot (configurable, 2-3 runs/day)."""
    if force:
        return True
    slots_raw = os.environ.get("ADZUNA_DAILY_SLOTS_UTC", "4,10,16").strip()
    if not slots_raw:
        return False
    now = now_utc or datetime.now(timezone.utc)
    try:
        slots = {int(x.strip()) for x in slots_raw.split(",") if x.strip()}
    except ValueError:
        slots = {4, 10, 16}
    return now.hour in slots


def match_company_to_registry(company_display_name, registry_employers):
    """Match an Adzuna company name locally against `registry_employers` (list of dicts).

    Returns `(match_type, employer_dict_or_None)` where `match_type` is one of:
      - `'registry'`  (exact canonical slug / verified alias / brand-safe match -> Channel C)
      - `'ambiguous'` (partial multi-match -> route to manual review)
      - `'external'`  (outside 320-employer registry -> Channel A)
    """
    raw = (company_display_name or "").strip()
    if not raw:
        return "external", None
    low = re.sub(r"\s+", " ", raw).lower()
    by_slug = {e["company_slug"]: e for e in registry_employers}

    # 1. Verified alias table
    alias_slug = VERIFIED_COMPANY_ALIASES.get(low)
    if alias_slug and alias_slug in by_slug:
        return "registry", by_slug[alias_slug]

    # 2. Exact canonical slug match
    slug = _slugify(raw)
    if slug in by_slug:
        return "registry", by_slug[slug]

    # 3. Brand-safe token match across registry
    matches = [e for e in registry_employers if employer_name_matches(e["company_name"], raw)]
    if len(matches) == 1:
        return "registry", matches[0]
    if len(matches) > 1:
        return "ambiguous", None
    return "external", None


def compute_response_fingerprint(raw_items):
    """Deterministic SHA-256 fingerprint of raw Adzuna items for downstream dedup."""
    sig = sorted(
        (
            str(it.get("id") or ""),
            (it.get("title") or "").strip().lower(),
            ((it.get("company") or {}).get("display_name") or "").strip().lower(),
            str(it.get("created") or ""),
        )
        for it in raw_items
    )
    return hashlib.sha256(json.dumps(sig, separators=(",", ":")).encode("utf-8")).hexdigest()


def _detect_adzuna_jd_completeness(desc):
    """Evidence-based classification for Adzuna descriptions (Adzuna API almost always returns snippets)."""
    text = _strip_html(desc)
    low = text.lower()
    if not text:
        return "unknown"
    has_trunc = any(h in low[-60:] for h in _TRUNCATION_HINTS) or low.endswith("...")
    has_resp = any(k in low for k in ("responsibilities", "what you will do", "key duties", "role overview"))
    has_qual = any(k in low for k in ("qualifications", "requirements", "skills required", "must have"))
    if has_trunc or not (has_resp and has_qual):
        return "snippet_only"
    return "full"


def run_adzuna_two_stage(
    registry_employers,
    *,
    session=None,
    queries=DEFAULT_ADZUNA_QUERIES,
    max_requests_per_run=None,
    max_requests_per_day=None,
    requests_used_today=0,
    max_pages_per_query=2,
    max_retries=2,
    timeout=15,
    previous_fingerprint=None,
    sleep=time.sleep,
):
    """Execute independent Stage 1 (targeted India BA queries) + Stage 2 (local registry matching).

    Never skips scheduled fetches based on `previous_fingerprint`; instead records `response_unchanged`
    so downstream scoring can skip redundant work while preserving all previously discovered vacancies.
    """
    app_id = os.environ.get("ADZUNA_APP_ID", "").strip()
    app_key = os.environ.get("ADZUNA_APP_KEY", "").strip()
    run_cap = int(max_requests_per_run if max_requests_per_run is not None else os.environ.get("ADZUNA_MAX_REQUESTS_PER_RUN", "16"))
    day_cap = int(max_requests_per_day if max_requests_per_day is not None else os.environ.get("ADZUNA_MAX_REQUESTS_PER_DAY", "48"))

    accounting = {
        "primary_requests": 0,
        "pagination_requests": 0,
        "retry_requests": 0,
        "total_http_requests": 0,
        "budget_cap_run": run_cap,
        "budget_cap_day": day_cap,
        "budget_exhausted": False,
    }
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if not app_id or not app_key:
        return {
            "status": "SKIPPED_NO_CREDENTIALS",
            "queried_at": now_iso,
            "response_fingerprint": None,
            "response_unchanged": False,
            "accounting": accounting,
            "items": [],
            "matched_registry_slugs": [],
            "errors": ["ADZUNA_APP_ID / ADZUNA_APP_KEY not configured"],
            "funnel_stage1_2": {
                "raw_retrieved": 0,
                "unique_after_dedup": 0,
                "matched_registry_channel_c": 0,
                "outside_registry_channel_a": 0,
                "ambiguous_manual_review": 0,
            },
        }

    sess = session or requests.Session()
    raw_items = []
    errors = []

    def _can_spend():
        if accounting["total_http_requests"] >= run_cap:
            accounting["budget_exhausted"] = True
            return False
        if requests_used_today + accounting["total_http_requests"] >= day_cap:
            accounting["budget_exhausted"] = True
            return False
        return True

    # ---- Stage 1: Targeted India BA queries with bounded pagination & retries
    for what_q, where_q in queries:
        if not _can_spend():
            break
        for page in range(1, max_pages_per_query + 1):
            if not _can_spend():
                break
            url = f"https://api.adzuna.com/v1/api/jobs/in/search/{page}"
            params = {
                "app_id": app_id,
                "app_key": app_key,
                "what": what_q,
                "where": where_q,
                "results_per_page": 25,
                "sort_by": "date",
                "max_days_old": 21,
            }
            data = None
            for attempt in range(1, max_retries + 2):
                if attempt > 1 and not _can_spend():
                    break
                if attempt == 1:
                    if page == 1:
                        accounting["primary_requests"] += 1
                    else:
                        accounting["pagination_requests"] += 1
                else:
                    accounting["retry_requests"] += 1
                accounting["total_http_requests"] += 1
                try:
                    r = sess.get(url, params=params, headers=_HEADERS, timeout=timeout)
                    if r.status_code == 200:
                        data = r.json()
                        break
                    if r.status_code in (429, 500, 502, 503, 504) and attempt <= max_retries:
                        sleep(min(2 * attempt, 5))
                        continue
                    errors.append(f"adzuna({what_q}/{where_q} p{page}): HTTP {r.status_code}")
                    break
                except (requests.RequestException, ValueError) as exc:
                    if attempt <= max_retries:
                        sleep(min(2 * attempt, 5))
                        continue
                    errors.append(f"adzuna({what_q}/{where_q} p{page}): {type(exc).__name__}")
                    break
            if not isinstance(data, dict):
                break
            results = data.get("results") or []
            raw_items.extend(results)
            if len(results) < 25:
                break  # no more pages

    resp_fp = compute_response_fingerprint(raw_items)
    unchanged = bool(previous_fingerprint and resp_fp == previous_fingerprint)

    # ---- Stage 2: Deduplicate by (source + source_job_id) and verified req_id, then match registry locally
    deduped = []
    seen_source_ids = set()
    seen_req_ids = set()
    matched_c = 0
    outside_a = 0
    ambiguous_cnt = 0
    matched_slugs = set()

    for it in raw_items:
        src_id = str(it.get("id") or "").strip()
        if not src_id:
            continue
        source_key = f"adzuna_in::{src_id}"
        if source_key in seen_source_ids:
            continue
        seen_source_ids.add(source_key)

        # Extract optional verified requisition_id if present without merging distinct req IDs
        req_id = str(it.get("requisition_id") or "").strip() or None
        if req_id:
            if req_id in seen_req_ids:
                continue
            seen_req_ids.add(req_id)

        comp_name = ((it.get("company") or {}).get("display_name") or "").strip() or "Unknown Employer"
        match_type, emp_row = match_company_to_registry(comp_name, registry_employers)
        adzuna_url = (it.get("redirect_url") or "").strip()
        direct_url = (it.get("direct_apply_url") or "").strip() or None
        apply_url = direct_url or adzuna_url
        if not apply_url:
            continue

        if match_type == "registry" and emp_row:
            matched_c += 1
            slug = emp_row["company_slug"]
            matched_slugs.add(slug)
            channel = "channel_c_fallback"
            careers_url = emp_row.get("careers_url") or apply_url
        elif match_type == "ambiguous":
            ambiguous_cnt += 1
            slug = _slugify(comp_name)
            channel = "channel_a_broad"
            careers_url = apply_url
        else:
            outside_a += 1
            slug = _slugify(comp_name)
            channel = "channel_a_broad"
            careers_url = apply_url

        loc_raw = ((it.get("location") or {}).get("display_name") or "India").strip()
        loc_text = loc_raw if "india" in loc_raw.lower() else f"{loc_raw}, India"
        desc = _strip_html(it.get("description"))
        jd_comp = _detect_adzuna_jd_completeness(desc)
        host = (urlsplit(apply_url).hostname or "").lower()

        emp_stub = {
            "company_slug": slug,
            "name": emp_row["company_name"] if emp_row else comp_name,
            "platform": "adzuna_india",
            "verified_careers_url": careers_url,
            "host_allowlist": [host] if host else [],
            "date_field_type": "posted_date",
        }
        raw_job = {
            "requisition_id": req_id or f"ADZ-{src_id}",
            "source_job_id": src_id,
            "title": _strip_html(it.get("title")),
            "apply_url": apply_url,
            "adzuna_url": adzuna_url,
            "direct_employer_url": direct_url,
            "location_text": loc_text,
            "country": "India",
            "posted_date_raw": it.get("created"),
            "description": desc,
            "jd_completeness": jd_comp,
            "status": "open",
            "detail_verified": bool(direct_url),
            "source_channel": channel,
            "source_feed": "adzuna_india",
            "ambiguous_company_match": (match_type == "ambiguous"),
        }
        deduped.append((emp_stub, raw_job))

    return {
        "status": "OK" if not errors else "PARTIAL",
        "queried_at": now_iso,
        "response_fingerprint": resp_fp,
        "response_unchanged": unchanged,
        "accounting": accounting,
        "items": deduped,
        "matched_registry_slugs": sorted(matched_slugs),
        "errors": errors,
        "funnel_stage1_2": {
            "raw_retrieved": len(raw_items),
            "unique_after_dedup": len(deduped),
            "matched_registry_channel_c": matched_c,
            "outside_registry_channel_a": outside_a,
            "ambiguous_manual_review": ambiguous_cnt,
        },
    }
