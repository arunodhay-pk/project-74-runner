"""Two-Stage SerpApi Google Jobs India Collector (Channels A & C).

Uses `https://serpapi.com/search.json` (`engine=google_jobs`, `gl=in`, `hl=en`) with strict
free-tier budget guards (default 1 daily slot x 7 queries = ~210 calls/month, safely inside
SerpApi's 250/month free tier).

- Stage 1: Targeted Indian Business Analyst / Process Improvement / Enterprise Operations
  queries across Bengaluru, Hyderabad, Chennai, Kochi, and India-Remote.
- Stage 2: Local canonical/alias matching against the 320-employer registry:
    - exact registry match -> `channel_c_fallback` (`FALLBACK_COVERED`)
    - outside registry     -> `channel_a_broad`
- Full JD support: Google Jobs returns complete descriptions and direct `apply_options` links,
  so complete descriptions classify as `jd_completeness = 'full'` for direct `validated_score`.
"""
from datetime import datetime, timedelta, timezone
import hashlib
import json
import os
import re
import time
from urllib.parse import urlsplit

import requests

from connectors.adzuna_india import match_company_to_registry
from scripts import db_manager as dbm

SERPAPI_ENDPOINT = "https://serpapi.com/search.json"

EVEN_DAY_QUERIES = (
    "Business Analyst Bengaluru",
    "Business Analyst Hyderabad",
    "Business Analyst Chennai",
    "Business Analyst Kochi",
    "Business Analyst India Remote",
    "Oracle Business Analyst OR ERP Business Analyst India",
    "Process Improvement Analyst OR Operations Analyst South India",
)

ODD_DAY_QUERIES = (
    "Salesforce Business Analyst OR CRM Business Analyst India",
    "Functional Business Analyst OR IT Business Analyst Bengaluru",
    "Functional Business Analyst OR IT Business Analyst Hyderabad",
    "Product Analyst OR Systems Analyst South India",
    "Business Analyst Bengaluru SQL OR Agile",
    "Business Analyst Hyderabad SQL OR Agile",
    "Business Analyst Chennai OR Kochi",
)

DEFAULT_SERPAPI_QUERIES = EVEN_DAY_QUERIES


def select_serpapi_queries(now_utc=None):
    """Select 7 fresh queries alternating by UTC day-of-year parity (`day % 2`)."""
    now = now_utc or datetime.now(timezone.utc)
    day_of_year = now.timetuple().tm_yday
    if day_of_year % 2 == 0:
        return EVEN_DAY_QUERIES, "even"
    return ODD_DAY_QUERIES, "odd"

_TIER1_ATS_DOMAINS = (
    "myworkdayjobs.com", "greenhouse.io", "lever.co", "smartrecruiters.com",
    "oraclecloud.com", "icims.com", "successfactors.com", "successfactors.eu",
    "sapsf.com", "jobs2web.com", "taleo.net", "ashbyhq.com", "darwinbox.in",
    "keka.com", "bamboohr.com", "jobvite.com", "ibegin.tcs.com",
)

_TIER2_TRUSTED_BOARDS = {
    "linkedin.com": "LinkedIn",
    "naukri.com": "Naukri",
    "wellfound.com": "Wellfound",
    "instahyre.com": "Instahyre",
    "hirist.tech": "Hirist",
    "glassdoor.co.in": "Glassdoor",
    "glassdoor.com": "Glassdoor",
    "indeed.co.in": "Indeed",
    "indeed.com": "Indeed",
}

_TIER3_BLOCKED_DOMAINS = (
    "shine.com", "timesjobs.com", "freshersworld.com", "apna.co", "workindia.in",
    "quikr.com", "jobrapido", "bebee.com", "talent.com", "whatjobs", "adzuna.",
    "jooble.", "learn4good.com", "postjobfree.com", "click.appcast.io",
    "simplyhired.", "foundit.", "jobleads.com", "myinternships.in", "mypivot.work",
    "kitjob.in", "bayt.com", "grabjobs.co", "ziprecruiter.com",
)

_NON_JOB_PATH_RE = re.compile(
    r"(?i)(?:/job-search(?:/|$)|/jobs-in-[^/]+/?$|/register(?:/|$)|/login(?:/|$)|/signin(?:/|$)|/signup(?:/|$))"
)

_COMPANY_STOP = frozenset({
    "private", "limited", "pvt", "ltd", "inc", "llc", "corp", "corporation",
    "india", "global", "technologies", "technology", "solutions", "services", "group",
    "software", "systems", "consulting", "consultancy", "staffing", "careers",
})


def _slugify(name):
    s = re.sub(r"[^a-z0-9]+", "_", (name or "unknown").lower()).strip("_")
    return s or "unknown"


def should_run_serpapi_today(now_utc=None, already_ran_today=False, force=False, min_hour_utc=4):
    """Cron-delay-safe daily trigger: runs on the first slot at/after `min_hour_utc` (04:00 UTC)
    if SerpApi has NOT yet run today (from `usage_logs`). Strictly <=1 scheduled run/day.
    """
    if force:
        return True
    if already_ran_today:
        return False
    now = now_utc or datetime.now(timezone.utc)
    return now.hour >= int(min_hour_utc)


def should_run_serpapi_slot(now_utc=None, force=False):
    """Backward-compatible slot helper (checks `SERPAPI_DAILY_SLOTS_UTC` min hour)."""
    if force:
        return True
    slots_raw = os.environ.get("SERPAPI_DAILY_SLOTS_UTC", "4").strip()
    if not slots_raw:
        return False
    now = now_utc or datetime.now(timezone.utc)
    try:
        slots = {int(x.strip()) for x in slots_raw.split(",") if x.strip()}
    except ValueError:
        slots = {4}
    return now.hour in slots


def is_non_job_url(url):
    """Reject generic search pages, login/register walls, or root homepages with no job slug."""
    if not url or not str(url).lower().startswith("https://"):
        return True
    sp = urlsplit(str(url).strip())
    path = (sp.path or "").strip()
    if path in ("", "/") and not sp.query:
        return True
    if _NON_JOB_PATH_RE.search(path):
        return True
    return False


def classify_apply_url(url, company_name="", registry_careers_url="", option_title=""):
    """Classify a single apply URL into `(tier, source_name)`.

    Tiers:
      - `direct_ats`      (Tier 1: known ATS platform)
      - `company_career`  (Tier 1: official company career portal / matching employer domain)
      - `trusted_board`   (Tier 2: LinkedIn, Naukri, Wellfound, Instahyre, Hirist, Glassdoor, Indeed)
      - `untrusted`       (Tier 3: Shine, spam aggregators, non-job URLs, or unknown third parties)
    """
    if is_non_job_url(url):
        return "untrusted", "Blocked (Non-Job URL)"
    host = (urlsplit(str(url).strip()).hostname or "").lower()
    if not host:
        return "untrusted", "Blocked"

    # Explicit Tier 3 blocklist always wins
    if any(b in host for b in _TIER3_BLOCKED_DOMAINS):
        return "untrusted", host

    # Tier 1A: Known ATS domains
    for ats in _TIER1_ATS_DOMAINS:
        if host == ats or host.endswith("." + ats) or ats in host:
            label = "Workday" if "myworkdayjobs" in host else (
                "Greenhouse" if "greenhouse" in host else (
                "Lever" if "lever.co" in host else (
                "Oracle Cloud" if "oraclecloud" in host else (
                "SmartRecruiters" if "smartrecruiters" in host else (
                "iCIMS" if "icims" in host else (
                "SuccessFactors" if ("successfactors" in host or "sapsf" in host or "jobs2web" in host) else "Official ATS"))))))
            return "direct_ats", label

    # Tier 1B: Matches employer's verified registry careers_url host
    if registry_careers_url:
        reg_host = (urlsplit(registry_careers_url).hostname or "").lower()
        if reg_host and (host == reg_host or host.endswith("." + reg_host)):
            return "company_career", f"{company_name} Careers".strip() if company_name else "Official Portal"

    # Tier 2: Explicit trusted boards (checked BEFORE generic careers.* to avoid careers.shine.com etc.)
    for dom, label in _TIER2_TRUSTED_BOARDS.items():
        if host == dom or host.endswith("." + dom):
            return "trusted_board", label

    # Tier 1C: Official company subdomain (careers.* / jobs.*) or host containing employer brand token
    if host.startswith(("careers.", "jobs.")):
        return "company_career", f"{company_name} Careers".strip() if company_name else "Official Portal"

    brand_tokens = [
        t for t in re.findall(r"[a-z0-9]+", (company_name or "").lower())
        if len(t) >= 4 and t not in _COMPANY_STOP
    ]
    host_base = host.split(".")[0] if not host.startswith("www.") else (host.split(".")[1] if len(host.split(".")) > 1 else host)
    if brand_tokens and any(tok in host_base for tok in brand_tokens):
        return "company_career", f"{company_name} Careers".strip() if company_name else "Official Portal"

    return "untrusted", host


def select_trusted_apply_url(job_item, company_name="", registry_careers_url=""):
    """Rank ALL `apply_options` strictly: Tier 1 (direct_ats/company_career) > Tier 2 (trusted_board).
    Rejects Tier-3-only postings (`("", "untrusted", "Blocked")`).
    """
    options = job_item.get("apply_options") or []
    tier1, tier2 = [], []
    for opt in options:
        link = (opt.get("link") or "").strip()
        if not link:
            continue
        tier, src_name = classify_apply_url(
            link, company_name=company_name,
            registry_careers_url=registry_careers_url,
            option_title=opt.get("title") or "",
        )
        if tier in ("direct_ats", "company_career"):
            tier1.append((0 if tier == "direct_ats" else 1, link, tier, src_name))
        elif tier == "trusted_board":
            # Prefer LinkedIn / Naukri first among trusted boards
            prio = 0 if src_name in ("LinkedIn", "Naukri") else 1
            tier2.append((prio, link, tier, src_name))
    if tier1:
        tier1.sort(key=lambda x: x[0])
        _, link, tier, src_name = tier1[0]
        return link, tier, src_name
    if tier2:
        tier2.sort(key=lambda x: x[0])
        _, link, tier, src_name = tier2[0]
        return link, tier, src_name
    return "", "untrusted", "Blocked"


def pick_best_apply_url(job_item, company_name="", registry_careers_url=""):
    """Compatibility wrapper returning `(url, is_tier1)`."""
    url, tier, _ = select_trusted_apply_url(job_item, company_name=company_name, registry_careers_url=registry_careers_url)
    return url, tier in ("direct_ats", "company_career")


def parse_google_jobs_posted_at(posted_at, now_utc=None):
    """Convert Google Jobs relative timestamps ('2 days ago', '14 hours ago') into ISO YYYY-MM-DD."""
    if not posted_at:
        return None
    s = str(posted_at).strip().lower()
    now = now_utc or datetime.now(timezone.utc)
    if s in ("just now", "today") or re.search(r"\b(\d+)\s*(?:minute|min|hour|hr)s?\s*ago\b", s):
        return now.date().isoformat()
    if s == "yesterday":
        return (now - timedelta(days=1)).date().isoformat()
    m_days = re.search(r"\b(\d+)\+?\s*days?\s*ago\b", s)
    if m_days:
        days = int(m_days.group(1))
        if "+" in s and days >= 30:
            return f"Posted {days}+ Days Ago"  # triggers Gate 3 stale exclusion
        return (now - timedelta(days=days)).date().isoformat()
    m_weeks = re.search(r"\b(\d+)\s*weeks?\s*ago\b", s)
    if m_weeks:
        return (now - timedelta(days=int(m_weeks.group(1)) * 7)).date().isoformat()
    m_months = re.search(r"\b(\d+)\s*months?\s*ago\b", s)
    if m_months:
        return (now - timedelta(days=int(m_months.group(1)) * 30)).date().isoformat()
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", s):
        return s
    return None


def _stable_job_id(job_item):
    jid = (job_item.get("job_id") or "").strip()
    if jid:
        return hashlib.sha256(jid.encode("utf-8")).hexdigest()[:12]
    sig = f"{job_item.get('company_name','')}|{job_item.get('title','')}|{job_item.get('location','')}"
    return hashlib.sha256(sig.encode("utf-8")).hexdigest()[:12]


def run_serpapi_google_jobs(
    registry_employers,
    *,
    session=None,
    queries=None,
    max_requests_per_run=None,
    max_requests_per_day=None,
    requests_used_today=0,
    max_retries=1,
    timeout=20,
    now_utc=None,
    sleep=time.sleep,
):
    """Execute Two-Stage SerpApi Google Jobs India discovery with strict free-tier budget guard."""
    api_key = os.environ.get("SERPAPI_API_KEY", "").strip()
    run_cap = int(max_requests_per_run if max_requests_per_run is not None else os.environ.get("SERPAPI_MAX_REQUESTS_PER_RUN", "7"))
    day_cap = int(max_requests_per_day if max_requests_per_day is not None else os.environ.get("SERPAPI_MAX_REQUESTS_PER_DAY", "8"))
    now = now_utc or datetime.now(timezone.utc)
    now_iso = now.strftime("%Y-%m-%dT%H:%M:%SZ")
    if queries is None:
        queries, query_pool = select_serpapi_queries(now)
    else:
        query_pool = "custom"

    accounting = {
        "primary_requests": 0,
        "retry_requests": 0,
        "total_http_requests": 0,
        "budget_cap_run": run_cap,
        "budget_cap_day": day_cap,
        "budget_exhausted": False,
    }

    if not api_key:
        return {
            "status": "SKIPPED_NO_CREDENTIALS",
            "queried_at": now_iso,
            "accounting": accounting,
            "items": [],
            "matched_registry_slugs": [],
            "errors": ["SERPAPI_API_KEY not configured"],
            "funnel": {
                "raw_retrieved": 0,
                "unique_after_dedup": 0,
                "matched_registry_channel_c": 0,
                "outside_registry_channel_a": 0,
                "ambiguous_manual_review": 0,
            },
        }

    sess = session or requests.Session()
    raw_jobs = []
    errors = []

    def _can_spend():
        if accounting["total_http_requests"] >= run_cap:
            accounting["budget_exhausted"] = True
            return False
        if requests_used_today + accounting["total_http_requests"] >= day_cap:
            accounting["budget_exhausted"] = True
            return False
        return True

    # ---- Stage 1: Targeted India BA queries (never logging api_key)
    for q in queries:
        if not _can_spend():
            break
        params = {
            "engine": "google_jobs",
            "q": q,
            "gl": "in",
            "hl": "en",
            "chips": "date_posted:3days",
            "api_key": api_key,
        }
        data = None
        for attempt in range(1, max_retries + 2):
            if attempt > 1 and not _can_spend():
                break
            if attempt == 1:
                accounting["primary_requests"] += 1
            else:
                accounting["retry_requests"] += 1
            accounting["total_http_requests"] += 1
            try:
                r = sess.get(SERPAPI_ENDPOINT, params=params, timeout=timeout)
                if r.status_code == 200:
                    data = r.json()
                    if isinstance(data, dict) and data.get("error"):
                        errors.append(f"serpapi({q}): {str(data.get('error'))[:120]}")
                        data = None
                    break
                if r.status_code in (429, 500, 502, 503, 504) and attempt <= max_retries:
                    sleep(min(2 * attempt, 5))
                    continue
                errors.append(f"serpapi({q}): HTTP {r.status_code}")
                break
            except (requests.RequestException, ValueError) as exc:
                if attempt <= max_retries:
                    sleep(min(2 * attempt, 5))
                    continue
                errors.append(f"serpapi({q}): {type(exc).__name__}")
                break
        if isinstance(data, dict):
            raw_jobs.extend(data.get("jobs_results") or [])

    # ---- Stage 2: Deduplicate, enforce 3-tier trusted link gate, and match against 320-employer registry
    deduped = []
    seen_ids = set()
    matched_c = 0
    outside_a = 0
    ambiguous_cnt = 0
    untrusted_blocked = 0
    matched_slugs = set()

    for it in raw_jobs:
        sid = _stable_job_id(it)
        if sid in seen_ids:
            continue
        seen_ids.add(sid)

        title = (it.get("title") or "").strip()
        comp_name = (it.get("company_name") or "").strip() or "Unknown Employer"
        if not title:
            continue

        match_type, emp_row = match_company_to_registry(comp_name, registry_employers)
        reg_url = (emp_row.get("careers_url") or "") if emp_row else ""
        apply_url, source_tier, source_name = select_trusted_apply_url(
            it, company_name=comp_name, registry_careers_url=reg_url,
        )
        if not apply_url or source_tier == "untrusted":
            untrusted_blocked += 1
            continue

        is_direct_employer = source_tier in ("direct_ats", "company_career")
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

        loc_raw = (it.get("location") or "India").strip()
        if "india" not in loc_raw.lower():
            loc_text = f"{loc_raw}, India"
        else:
            loc_text = loc_raw
        ext = it.get("detected_extensions") or {}
        if ext.get("work_from_home") and "remote" not in loc_text.lower():
            loc_text = f"{loc_text} (Remote)"

        desc = (it.get("description") or "").strip()
        # Google Jobs returns full descriptions; verify via evidence classifier
        jd_comp = dbm.classify_jd_completeness(
            source_channel=channel,
            description=desc,
            detail_verified=True,
        )
        # If Google Jobs returned a rich multi-section JD (non-truncated), treat as full
        if jd_comp == "unknown" and len(desc) >= 400 and not desc.rstrip().endswith(("...", "…")):
            jd_comp = "full"

        posted_iso = parse_google_jobs_posted_at(ext.get("posted_at"), now_utc=now)
        host = (urlsplit(apply_url).hostname or "").lower()

        emp_stub = {
            "company_slug": slug,
            "name": emp_row["company_name"] if emp_row else comp_name,
            "platform": "serpapi_google_jobs",
            "verified_careers_url": careers_url,
            "host_allowlist": [host] if host else [],
            "date_field_type": "posted_date",
        }
        raw_job = {
            "requisition_id": f"GJ-{sid}",
            "source_job_id": sid,
            "title": title,
            "apply_url": apply_url,
            "location_text": loc_text,
            "country": "India",
            "posted_date_raw": posted_iso,
            "description": desc,
            "salary_text": (ext.get("salary") or "").strip() or None,
            "jd_completeness": jd_comp,
            "status": "open",
            "detail_verified": True,
            "is_direct_employer_url": is_direct_employer,
            "apply_source_tier": source_tier,
            "apply_source_name": source_name,
            "source_channel": channel,
            "source_feed": "serpapi_google_jobs",
            "ambiguous_company_match": (match_type == "ambiguous"),
        }
        deduped.append((emp_stub, raw_job))

    return {
        "status": "OK" if not errors else "PARTIAL",
        "queried_at": now_iso,
        "query_pool": query_pool,
        "accounting": accounting,
        "items": deduped,
        "matched_registry_slugs": sorted(matched_slugs),
        "errors": errors,
        "funnel": {
            "raw_retrieved": len(raw_jobs),
            "unique_after_dedup": len(deduped),
            "untrusted_blocked": untrusted_blocked,
            "matched_registry_channel_c": matched_c,
            "outside_registry_channel_a": outside_a,
            "ambiguous_manual_review": ambiguous_cnt,
        },
    }


def fetch_serpapi_account_usage(api_key=None, session=None, timeout=10):
    """Query SerpApi's free Account API (0 search credits) for exact monthly quota usage.

    Never logs or exposes `api_key`. Returns `{"month_used": int|None, "month_limit": int}` or None.
    """
    key = (api_key if api_key is not None else os.environ.get("SERPAPI_API_KEY", "")).strip()
    if not key:
        return None
    sess = session or requests.Session()
    try:
        r = sess.get("https://serpapi.com/account.json", params={"api_key": key}, timeout=timeout)
        if r.status_code != 200:
            return None
        data = r.json() or {}
        used = data.get("this_month_usage")
        limit = data.get("searches_per_month") or 250
        return {
            "month_used": int(used) if used is not None else None,
            "month_limit": int(limit),
        }
    except (requests.RequestException, ValueError, TypeError):
        return None
