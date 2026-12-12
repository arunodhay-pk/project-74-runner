"""Channel A — Broad India Market Discovery (`source_channel = 'channel_a_broad'`).

Queries permitted public job APIs and RSS/JSON feeds for Business Analyst, Process Improvement,
and Enterprise Operations roles across Bengaluru, South India, and India-Remote, even for
employers outside the 320-company master registry.
"""
import html as _html
import json
import os
import re
import xml.etree.ElementTree as ET
from urllib.parse import urlsplit

import requests

_HEADERS = {
    "User-Agent": "Project74-Discovery/2.0 (+https://github.com/arunodhay-pk)",
    "Accept": "application/json, application/xml, text/xml;q=0.9, */*;q=0.8",
}

DEFAULT_QUERIES = (
    "Business Analyst",
    "Process Improvement Analyst",
    "Operations Analyst",
)

INDIA_REMOTE_HINTS = (
    "india", "bengaluru", "bangalore", "hyderabad", "chennai", "kochi", "cochin",
    "coimbatore", "thiruvananthapuram", "trivandrum", "mysuru", "mysore",
    "worldwide", "anywhere", "apac", "asia",
)


def _slugify(name):
    s = re.sub(r"[^a-z0-9]+", "_", (name or "unknown").lower()).strip("_")
    return s or "unknown"


def _strip_html(raw):
    if not raw:
        return ""
    return re.sub(r"\s+", " ", _html.unescape(re.sub(r"<[^>]+>", " ", str(raw)))).strip()


def _is_india_relevant(loc_text):
    t = (loc_text or "").lower()
    return any(tok in t for tok in INDIA_REMOTE_HINTS)


def _normalize_location_for_india(loc_text):
    t = (loc_text or "").strip()
    low = t.lower()
    if any(k in low for k in ("worldwide", "anywhere", "apac")):
        return f"{t} (India Remote)", "India"
    if "india" in low or any(c in low for c in ("bengaluru", "bangalore", "hyderabad", "chennai", "kochi", "coimbatore")):
        return t if "india" in low else f"{t}, India", "India"
    return t, None


def _make_emp_stub(company_name, apply_url):
    slug = _slugify(company_name)
    host = urlsplit(apply_url or "").hostname or ""
    return {
        "company_slug": slug,
        "name": company_name or slug,
        "platform": "broad_market",
        "verified_careers_url": apply_url,
        "host_allowlist": [host.lower()] if host else [],
        "date_field_type": "posted_date",
    }


def _fetch_adzuna_india(session, queries, title_filter=None, max_per_query=20):
    app_id = os.environ.get("ADZUNA_APP_ID", "").strip()
    app_key = os.environ.get("ADZUNA_APP_KEY", "").strip()
    if not app_id or not app_key:
        return [], []
    results, errors = [], []
    for q in queries:
        url = "https://api.adzuna.com/v1/api/jobs/in/search/1"
        params = {
            "app_id": app_id,
            "app_key": app_key,
            "what": q,
            "results_per_page": min(max_per_query, 50),
            "sort_by": "date",
            "max_days_old": 21,
        }
        try:
            r = session.get(url, params=params, headers=_HEADERS, timeout=15)
            if r.status_code != 200:
                errors.append(f"adzuna({q}): HTTP {r.status_code}")
                continue
            data = r.json()
        except (requests.RequestException, ValueError) as exc:
            errors.append(f"adzuna({q}): {exc}")
            continue
        for item in data.get("results") or []:
            title = item.get("title") or ""
            if title_filter and not title_filter(title):
                continue
            company = (item.get("company") or {}).get("display_name") or "Unknown Employer"
            loc = (item.get("location") or {}).get("display_name") or "India"
            apply_url = item.get("redirect_url") or ""
            if not apply_url:
                continue
            loc_text, country = _normalize_location_for_india(loc)
            raw = {
                "requisition_id": str(item.get("id") or "") or None,
                "title": _strip_html(title),
                "apply_url": apply_url,
                "location_text": loc_text,
                "country": country or "India",
                "posted_date_raw": item.get("created"),
                "description": _strip_html(item.get("description")),
                "status": "open",
                "detail_verified": True,
                "source_channel": "channel_a_broad",
                "source_feed": "adzuna_india",
            }
            results.append((_make_emp_stub(company, apply_url), raw))
    return results, errors


def _fetch_remotive(session, title_filter=None):
    results, errors = [], []
    try:
        r = session.get(
            "https://remotive.com/api/remote-jobs",
            params={"search": "business analyst"},
            headers=_HEADERS,
            timeout=15,
        )
        if r.status_code != 200:
            return [], [f"remotive: HTTP {r.status_code}"]
        data = r.json()
    except (requests.RequestException, ValueError) as exc:
        return [], [f"remotive: {exc}"]

    for item in data.get("jobs") or []:
        title = item.get("title") or ""
        if title_filter and not title_filter(title):
            continue
        loc = item.get("candidate_required_location") or ""
        if not _is_india_relevant(loc):
            continue
        company = item.get("company_name") or "Unknown Employer"
        apply_url = item.get("url") or ""
        if not apply_url:
            continue
        loc_text, country = _normalize_location_for_india(loc)
        raw = {
            "requisition_id": str(item.get("id") or "") or None,
            "title": _strip_html(title),
            "apply_url": apply_url,
            "location_text": loc_text,
            "country": country,
            "posted_date_raw": item.get("publication_date"),
            "description": _strip_html(item.get("description")),
            "status": "open",
            "detail_verified": True,
            "source_channel": "channel_a_broad",
            "source_feed": "remotive",
        }
        results.append((_make_emp_stub(company, apply_url), raw))
    return results, errors


def _fetch_jobicy(session, title_filter=None):
    results, errors = [], []
    try:
        r = session.get(
            "https://jobicy.com/api/v2/remote-jobs",
            params={"count": 30, "tag": "business analyst"},
            headers=_HEADERS,
            timeout=15,
        )
        if r.status_code != 200:
            return [], [f"jobicy: HTTP {r.status_code}"]
        data = r.json()
    except (requests.RequestException, ValueError) as exc:
        return [], [f"jobicy: {exc}"]

    for item in data.get("jobs") or []:
        title = item.get("jobTitle") or ""
        if title_filter and not title_filter(title):
            continue
        loc = item.get("jobGeo") or ""
        if not _is_india_relevant(loc):
            continue
        company = item.get("companyName") or "Unknown Employer"
        apply_url = item.get("url") or ""
        if not apply_url:
            continue
        loc_text, country = _normalize_location_for_india(loc)
        raw = {
            "requisition_id": str(item.get("id") or "") or None,
            "title": _strip_html(title),
            "apply_url": apply_url,
            "location_text": loc_text,
            "country": country,
            "posted_date_raw": item.get("pubDate"),
            "description": _strip_html(item.get("jobExcerpt") or item.get("jobDescription")),
            "status": "open",
            "detail_verified": True,
            "source_channel": "channel_a_broad",
            "source_feed": "jobicy",
        }
        results.append((_make_emp_stub(company, apply_url), raw))
    return results, errors


def _fetch_custom_rss_feeds(session, feed_urls, title_filter=None):
    results, errors = [], []
    for feed_url in feed_urls:
        try:
            r = session.get(feed_url, headers=_HEADERS, timeout=15)
            if r.status_code != 200:
                errors.append(f"rss({feed_url}): HTTP {r.status_code}")
                continue
            root = ET.fromstring(r.text)
        except (requests.RequestException, ET.ParseError) as exc:
            errors.append(f"rss({feed_url}): {exc}")
            continue
        for item in root.findall(".//item"):
            title = _strip_html(item.findtext("title"))
            if not title or (title_filter and not title_filter(title)):
                continue
            link = (item.findtext("link") or "").strip()
            if not link:
                continue
            desc = _strip_html(item.findtext("description"))
            loc_raw = _strip_html(item.findtext("location")) or "India"
            if not _is_india_relevant(f"{loc_raw} {title} {desc[:300]}"):
                continue
            company = _strip_html(item.findtext("company")) or (urlsplit(link).hostname or "broad_market")
            loc_text, country = _normalize_location_for_india(loc_raw)
            raw = {
                "requisition_id": _strip_html(item.findtext("guid")) or None,
                "title": title,
                "apply_url": link,
                "location_text": loc_text,
                "country": country or "India",
                "posted_date_raw": item.findtext("pubDate"),
                "description": desc,
                "status": "open",
                "detail_verified": True,
                "source_channel": "channel_a_broad",
                "source_feed": "rss",
            }
            results.append((_make_emp_stub(company, link), raw))
    return results, errors


def discover_broad_market(session=None, title_filter=None, queries=DEFAULT_QUERIES):
    """Run Channel A broad India market discovery across permitted public feeds.

    Returns `(items, errors)` where `items` is a list of `(emp_stub, raw_job)` tuples.
    """
    sess = session or requests.Session()
    all_items, all_errors = [], []

    for fetcher in (
        lambda: _fetch_adzuna_india(sess, queries, title_filter=title_filter),
        lambda: _fetch_remotive(sess, title_filter=title_filter),
        lambda: _fetch_jobicy(sess, title_filter=title_filter),
    ):
        items, errs = fetcher()
        all_items.extend(items)
        all_errors.extend(errs)

    extra_raw = os.environ.get("BROAD_MARKET_FEEDS_JSON", "").strip()
    if extra_raw:
        try:
            feed_urls = json.loads(extra_raw)
            if isinstance(feed_urls, list):
                items, errs = _fetch_custom_rss_feeds(sess, feed_urls, title_filter=title_filter)
                all_items.extend(items)
                all_errors.extend(errs)
        except ValueError as exc:
            all_errors.append(f"BROAD_MARKET_FEEDS_JSON invalid: {exc}")

    return all_items, all_errors
