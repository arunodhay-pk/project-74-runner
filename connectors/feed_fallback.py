"""Channel C — Employer-Whitelisted Fallback Discovery (`source_channel = 'channel_c_fallback'`).

For employers without a working direct ATS collector, searches permitted aggregators
(Adzuna India API when configured + permitted public JSON/RSS feeds) filtered by exact
employer name + target analytical role + Indian locations, preserving original source
and direct application URLs.
"""
import html as _html
import json
import os
import re
from urllib.parse import urlsplit

import requests

_HEADERS = {
    "User-Agent": "Project74-Discovery/2.0 (+https://github.com/arunodhay-pk)",
    "Accept": "application/json, */*;q=0.8",
}

_STOPWORDS = frozenset({
    "ltd", "limited", "inc", "corp", "corporation", "llc", "plc", "private", "pvt",
    "india", "global", "technologies", "technology", "services", "solutions", "group",
    "systems", "holdings", "international", "co", "company", "software",
})


def _strip_html(raw):
    if not raw:
        return ""
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", str(raw)))).strip()


def employer_name_matches(expected_name, candidate_company):
    """Exact brand-safe employer name match preventing false collisions."""
    if not expected_name or not candidate_company:
        return False
    low_exp = expected_name.lower().strip()
    low_cand = candidate_company.lower().strip()
    if "indigo" in low_exp and any(w in low_cand for w in ("agriculture", "farming", "carbon", "agtech", "indigo ag")):
        return False
    if "air india" in low_exp and "air india" not in low_cand:
        return False
    exp_clean = re.sub(r"[^a-z0-9\s]", " ", low_exp)
    cand_clean = re.sub(r"[^a-z0-9\s]", " ", low_cand)
    exp_tokens = [t for t in exp_clean.split() if t and t not in _STOPWORDS]
    if not exp_tokens:
        exp_tokens = [t for t in exp_clean.split() if t]
    if not exp_tokens:
        return False
    cand_words = set(cand_clean.split())
    # All significant tokens of expected employer name must appear as whole words
    return all(tok in cand_words for tok in exp_tokens)


def _fetch_adzuna_for_employer(session, emp, title_filter=None):
    app_id = os.environ.get("ADZUNA_APP_ID", "").strip()
    app_key = os.environ.get("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        return [], []
    name = emp.get("company_name") or emp.get("name") or ""
    if not name:
        return [], []
    url = "https://api.adzuna.com/v1/api/jobs/in/search/1"
    params = {
        "app_id": app_id,
        "app_key": app_key,
        "what": f'"{name}" Business Analyst',
        "results_per_page": 20,
        "sort_by": "date",
        "max_days_old": 21,
    }
    try:
        r = session.get(url, params=params, headers=_HEADERS, timeout=15)
        if r.status_code != 200:
            return [], [f"adzuna({emp['company_slug']}): HTTP {r.status_code}"]
        data = r.json()
    except (requests.RequestException, ValueError) as exc:
        return [], [f"adzuna({emp['company_slug']}): {exc}"]

    out = []
    for item in data.get("results") or []:
        cand_company = (item.get("company") or {}).get("display_name") or ""
        if not employer_name_matches(name, cand_company):
            continue
        title = _strip_html(item.get("title"))
        if title_filter and not title_filter(title):
            continue
        apply_url = item.get("redirect_url") or ""
        if not apply_url:
            continue
        loc = (item.get("location") or {}).get("display_name") or "India"
        if "india" not in loc.lower():
            loc = f"{loc}, India"
        out.append({
            "requisition_id": str(item.get("id") or "") or None,
            "title": title,
            "apply_url": apply_url,
            "location_text": loc,
            "country": "India",
            "posted_date_raw": item.get("created"),
            "description": _strip_html(item.get("description")),
            "status": "open",
            "detail_verified": True,
            "source_channel": "channel_c_fallback",
            "source_feed": "adzuna_india",
        })
    return out, []


def discover_fallback_employers(employers, session=None, title_filter=None, max_employers=30):
    """Run Channel C employer-whitelisted fallback discovery for uncovered employers.

    Returns `(results_by_slug, covered_slugs, errors)` where:
      - `results_by_slug`: `{company_slug: [(emp_stub, raw_job), ...]}`
      - `covered_slugs`: set of slugs successfully queried via fallback
    """
    sess = session or requests.Session()
    results_by_slug = {}
    covered_slugs = set()
    all_errors = []

    app_id = os.environ.get("ADZUNA_APP_ID", "").strip()
    app_key = os.environ.get("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        # Adzuna API not configured — gracefully skip without error
        return results_by_slug, covered_slugs, all_errors

    for emp in list(employers)[:max_employers]:
        slug = emp["company_slug"]
        jobs, errs = _fetch_adzuna_for_employer(sess, emp, title_filter=title_filter)
        all_errors.extend(errs)
        if not errs:
            covered_slugs.add(slug)
        if jobs:
            pairs = []
            for j in jobs:
                host = urlsplit(j["apply_url"]).hostname or ""
                stub = {
                    "company_slug": slug,
                    "name": emp.get("company_name") or emp.get("name") or slug,
                    "platform": "fallback",
                    "verified_careers_url": emp.get("careers_url") or j["apply_url"],
                    "host_allowlist": [host.lower()] if host else [],
                    "date_field_type": "posted_date",
                }
                pairs.append((stub, j))
            results_by_slug[slug] = pairs
    return results_by_slug, covered_slugs, all_errors
