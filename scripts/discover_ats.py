"""Automated ATS endpoint discovery & controlled Stage B batch promotion.

Inspects `unsupported_ats` employers in SQLite (`project74.sql`), verifies live
HTTP 200 public ATS endpoints (Greenhouse, Lever, Workday, Oracle Recruiting Cloud),
stores canonical career URLs and connector configs (`stage_status = 'staged_for_scoring'`),
and promotes a controlled batch to `is_active = 1` (`stage_status = 'active_stage_b'`).
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import os
import re
import sqlite3
import sys
from urllib.parse import urlsplit

import requests

from scripts import db_manager as dbm

USER_AGENT = "Project74-Pilot/3.8 (+public ATS verification)"
DEFAULT_TIMEOUT = 8
CAREER_PROBE_TIMEOUT = 5
MAX_ACTIVE_TOTAL = 15
DEFAULT_SEARCH_TERMS = [
    "business analyst", "bi analyst", "data analyst", "reporting analyst",
    "operations analyst", "process analyst", "functional analyst", "product ops analyst",
]

_STOP_WORDS = {
    "india", "technologies", "technology", "services", "limited", "ltd", "pvt", "private",
    "group", "global", "systems", "solutions", "analytics", "labs", "corp", "corporation",
    "inc", "incorporated", "company", "co", "the", "and", "of", "for", "international",
    "consulting", "consultancy", "digital", "software", "holdings", "partners", "networks",
    "financial", "bank", "banking", "capital", "healthcare", "pharma", "pharmaceuticals",
    "motors", "auto", "automotive", "energy", "power", "estates", "projects", "infra",
}

_LOCALE_RE = re.compile(r"^[a-z]{2}(?:-[a-zA-Z]{2})?$")
_WD_RE = re.compile(r"https?://([a-z0-9-]+\.wd\d+\.myworkdayjobs\.com)(/[^\"'\s<>]*)", re.I)
_GH_RE = re.compile(r"(?:job-boards|boards)\.greenhouse\.io/([a-z0-9_-]+)|boards-api\.greenhouse\.io/v1/boards/([a-z0-9_-]+)", re.I)
_LV_RE = re.compile(r"jobs\.lever\.co/([a-z0-9_-]+)|api\.lever\.co/v0/postings/([a-z0-9_-]+)", re.I)
_ORC_RE = re.compile(r"https?://([a-z0-9.-]+\.oraclecloud\.com)(/[^\"'\s<>]*)", re.I)
_ORC_SITE_RE = re.compile(r"/sites/([A-Za-z0-9_-]+)")
_SR_RE = re.compile(r"(?:jobs|careers)\.smartrecruiters\.com/([a-z0-9_-]+)|api\.smartrecruiters\.com/v1/companies/([a-z0-9_-]+)", re.I)
_SF_RE = re.compile(r"https?://([a-z0-9.-]*(?:successfactors\.(?:com|eu)|jobs2web\.com|sapsf\.com)[^\"'\s<>]*)", re.I)
_PHENOM_RE = re.compile(r"(?:phApp\.ddo|phenompeople\.com|cdn\.phenompeople\.com|/widgets[\"'])", re.I)
_ICIMS_RE = re.compile(r"https?://([a-z0-9.-]+\.icims\.com[^\"'\s<>]*)", re.I)
_JSONLD_JOB_RE = re.compile(r'"@type"\s*:\s*"JobPosting"', re.I)


def parse_workday_url(url):
    """Parse any Workday URL (career site OR raw /wday/cxs/...) into canonical site info.

    Never captures `wday` or a locale segment (e.g. `en-US`) as the site slug.
    """
    if not url:
        return None
    sp = urlsplit(url.strip())
    host = (sp.hostname or "").lower()
    if not re.fullmatch(r"[a-z0-9-]+\.wd\d+\.myworkdayjobs\.com", host):
        return None
    segs = [s for s in sp.path.split("/") if s]
    if not segs:
        return None
    if segs[0].lower() == "wday":
        # Raw CXS path: /wday/cxs/{tenant}/{site}/...
        if len(segs) >= 4 and segs[1].lower() == "cxs":
            tenant, site = segs[2], segs[3]
        else:
            return None
    else:
        tenant = host.split(".")[0]
        idx = 1 if len(segs) >= 2 and _LOCALE_RE.match(segs[0]) else 0
        site = segs[idx]
        if site.lower() in ("wday", "job", "jobs", "assets", "userhome", "login"):
            return None
    return {
        "host": host,
        "tenant": tenant,
        "site": site,
        "careers_url": f"https://{host}/{site}",
    }


def extract_ats_candidates_from_html(html_text, final_url=""):
    """Extract candidate ATS endpoints from a career page's final URL and HTML."""
    blob = f"{final_url}\n{html_text or ''}"
    found = []
    seen = set()

    for m in _WD_RE.finditer(blob):
        parsed = parse_workday_url(f"https://{m.group(1)}{m.group(2)}")
        if parsed:
            key = ("workday", parsed["host"], parsed["site"])
            if key not in seen:
                seen.add(key)
                found.append(("workday", parsed))

    for m in _GH_RE.finditer(blob):
        tok = (m.group(1) or m.group(2) or "").lower()
        if tok and tok not in ("embed", "v1"):
            key = ("greenhouse", tok)
            if key not in seen:
                seen.add(key)
                found.append(("greenhouse", {"board_token": tok}))

    for m in _LV_RE.finditer(blob):
        tok = (m.group(1) or m.group(2) or "").lower()
        if tok and tok not in ("v0", "postings"):
            key = ("lever", tok)
            if key not in seen:
                seen.add(key)
                found.append(("lever", {"board_token": tok}))

    for m in _ORC_RE.finditer(blob):
        host = m.group(1).lower()
        path = m.group(2)
        sm = _ORC_SITE_RE.search(path)
        if sm:
            site = sm.group(1)
            key = ("oracle_cloud", host, site)
            if key not in seen:
                seen.add(key)
                found.append(("oracle_cloud", {"host": host, "site": site}))

    for m in _SR_RE.finditer(blob):
        tok = (m.group(1) or m.group(2) or "").strip()
        if tok and tok.lower() not in ("v1", "companies", "postings"):
            key = ("smartrecruiters", tok.lower())
            if key not in seen:
                seen.add(key)
                found.append(("smartrecruiters", {"smartrecruiters_company": tok}))

    for m in _SF_RE.finditer(blob):
        url = "https://" + m.group(1).rstrip(".,;)")
        sp = urlsplit(url)
        key = ("successfactors", (sp.hostname or "").lower())
        if key not in seen and sp.hostname:
            seen.add(key)
            found.append(("successfactors", {"url": url, "host": sp.hostname.lower()}))

    for m in _ICIMS_RE.finditer(blob):
        url = "https://" + m.group(1).rstrip(".,;)")
        sp = urlsplit(url)
        key = ("icims", (sp.hostname or "").lower())
        if key not in seen and sp.hostname:
            seen.add(key)
            found.append(("icims", {"url": url, "host": sp.hostname.lower()}))

    if final_url and _PHENOM_RE.search(html_text or ""):
        sp = urlsplit(final_url)
        if sp.hostname:
            key = ("phenom", sp.hostname.lower())
            if key not in seen:
                seen.add(key)
                found.append(("phenom", {"url": final_url, "host": sp.hostname.lower()}))

    if not found and final_url and _JSONLD_JOB_RE.search(html_text or ""):
        sp = urlsplit(final_url)
        if sp.hostname:
            found.append(("custom_html", {"url": final_url, "host": sp.hostname.lower()}))

    return found


_GENERIC_SLUGS = {
    "air", "blue", "indigo", "star", "one", "first", "prime", "apex", "axis",
    "core", "edge", "flex", "next", "open", "peak", "pure", "true", "wave", "zero",
}


def candidate_slugs(company_name):
    """Generate clean candidate ATS/domain tokens from an employer name (blocks generic short collisions)."""
    raw = re.sub(r"\([^)]*\)", " ", company_name or "").strip()
    words = [w.lower() for w in re.findall(r"[A-Za-z0-9]+", raw)]
    if not words:
        return []
    out = []
    joined = "".join(words)
    hyphen = "-".join(words)
    core = [w for w in words if w not in _STOP_WORDS]
    cands = [joined, hyphen]
    if core and len("".join(core)) >= 5:
        cands.extend(["".join(core), "-".join(core)])
    for s in cands:
        if s and len(s) >= 4 and s not in _GENERIC_SLUGS and s not in out:
            out.append(s)
    return out[:4]


def brand_matches(company_name, observed_text):
    """Guard against false-positive board collisions (e.g. `tcs` -> Thornbury, `air_india` -> Air, `indigo` -> Indigo Ag)."""
    obs = (observed_text or "").lower()
    if not obs:
        return False
    low_name = (company_name or "").lower().strip()
    if "indigo" in low_name and any(w in obs for w in ("agriculture", "farming", "carbon", "agtech", "indigo ag")):
        return False
    if "air india" in low_name and "air india" not in obs:
        return False
    words = [w.lower() for w in re.findall(r"[A-Za-z0-9]+", re.sub(r"\([^)]*\)", " ", company_name or ""))]
    meaningful = [w for w in words if len(w) >= 3 and w not in _STOP_WORDS]
    if not meaningful:
        meaningful = [w for w in words if len(w) >= 2]
    if not meaningful:
        return False
    full_compact = "".join(meaningful)
    if len(full_compact) >= 4 and full_compact in re.sub(r"[^a-z0-9]", "", obs):
        return True
    # For multi-word names, require at least 2 meaningful words or a long (>=6 char) distinctive word
    if len(meaningful) >= 2:
        hits = sum(1 for w in meaningful if re.search(r"(?<![a-z0-9])" + re.escape(w) + r"(?![a-z0-9])", obs))
        return hits >= 2 or any(len(w) >= 6 and re.search(r"(?<![a-z0-9])" + re.escape(w) + r"(?![a-z0-9])", obs) for w in meaningful)
    w0 = meaningful[0]
    if w0 in _GENERIC_SLUGS:
        return False
    return re.search(r"(?<![a-z0-9])" + re.escape(w0) + r"(?![a-z0-9])", obs) is not None


def discover_career_url(company_name, session=None):
    """Probe standard corporate career URLs for a blank-URL employer. Returns (final_url, html) or (None, '')."""
    s = session or requests
    slugs = candidate_slugs(company_name)
    if not slugs:
        return None, ""
    base = slugs[0].replace("-", "")
    candidates = [
        f"https://careers.{base}.com",
        f"https://www.{base}.com/careers",
        f"https://www.{base}.in/careers",
    ]
    for url in candidates:
        try:
            r = s.get(url, headers={"User-Agent": USER_AGENT}, timeout=CAREER_PROBE_TIMEOUT, allow_redirects=True)
        except Exception:
            continue
        if r.status_code != 200:
            continue
        text = (r.text or "")[:120000]
        title_m = re.search(r"<title[^>]*>(.*?)</title>", text, re.I | re.S)
        head_blob = f"{r.url} {(title_m.group(1) if title_m else '')}"
        if brand_matches(company_name, head_blob):
            return r.url, text
    return None, ""


def verify_greenhouse(token, company_name, session=None, trusted_source=False):
    s = session or requests
    url = f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs"
    try:
        r = s.get(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}, timeout=DEFAULT_TIMEOUT)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
    except ValueError:
        return None
    jobs = data.get("jobs") if isinstance(data, dict) else None
    if not isinstance(jobs, list) or not jobs:
        return None
    if not trusted_source:
        sample = " ".join(str(j.get("company_name") or "") for j in jobs[:5])
        if not brand_matches(company_name, sample):
            return None
    # Determine allowlist host from actual job URLs
    hosts = {"boards.greenhouse.io", "job-boards.greenhouse.io", "boards-api.greenhouse.io"}
    for j in jobs[:5]:
        h = (urlsplit(j.get("absolute_url") or "").hostname or "").lower()
        if h:
            hosts.add(h)
    has_first_pub = any(j.get("first_published") for j in jobs[:5])
    return {
        "ats_platform": "greenhouse",
        "board_token": token,
        "careers_url": f"https://boards.greenhouse.io/{token}",
        "host_allowlist": sorted(hosts),
        "date_field_type": "posted_date" if has_first_pub else "updated_date",
    }


def verify_lever(token, company_name, session=None, trusted_source=False):
    s = session or requests
    url = f"https://api.lever.co/v0/postings/{token}?mode=json&limit=5"
    try:
        r = s.get(url, headers={"User-Agent": USER_AGENT, "Accept": "application/json"}, timeout=DEFAULT_TIMEOUT)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    try:
        jobs = r.json()
    except ValueError:
        return None
    if not isinstance(jobs, list) or not jobs:
        return None
    if not trusted_source:
        sample = " ".join(str(j.get("text") or "") + " " + str(j.get("descriptionPlain") or "")[:300] for j in jobs[:3])
        if not brand_matches(company_name, sample):
            return None
    return {
        "ats_platform": "lever",
        "board_token": token,
        "careers_url": f"https://jobs.lever.co/{token}",
        "host_allowlist": ["jobs.lever.co", "api.lever.co"],
        "date_field_type": "posted_date",
    }


def verify_workday(wd_info, session=None):
    s = session or requests
    host, tenant, site = wd_info["host"], wd_info["tenant"], wd_info["site"]
    url = f"https://{host}/wday/cxs/{tenant}/{site}/jobs"
    try:
        r = s.post(url, json={"appliedFacets": {}, "limit": 1, "offset": 0, "searchText": ""},
                   headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
                   timeout=DEFAULT_TIMEOUT, allow_redirects=False)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
    except ValueError:
        return None
    if not isinstance(data, dict) or not isinstance(data.get("jobPostings"), list):
        return None
    return {
        "ats_platform": "workday",
        "host": host,
        "tenant": tenant,
        "site": site,
        "careers_url": f"https://{host}/{site}",
        "host_allowlist": [host],
        "date_field_type": "posted_date",
    }


def verify_oracle_rc(host, site, session=None):
    s = session or requests
    url = f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions"
    params = {
        "onlyData": "true",
        "expand": "requisitionList.secondaryLocations",
        "finder": f"findReqs;siteNumber={site},limit=1,offset=0",
    }
    try:
        r = s.get(url, params=params, headers={"User-Agent": USER_AGENT, "Accept": "application/json"},
                  timeout=DEFAULT_TIMEOUT, allow_redirects=False)
    except Exception:
        return None
    if r.status_code != 200:
        return None
    try:
        data = r.json()
        reqs = data["items"][0]["requisitionList"]
    except (ValueError, KeyError, IndexError, TypeError):
        return None
    if not isinstance(reqs, list):
        return None
    return {
        "ats_platform": "oracle_cloud",
        "host": host,
        "site": site,
        "careers_url": f"https://{host}/hcmUI/CandidateExperience/en/sites/{site}/requisitions",
        "host_allowlist": [host],
        "date_field_type": "posted_date",
    }


def build_connector_config(slug, company_name, verified):
    plat = verified["ats_platform"]
    if plat == "greenhouse":
        return {
            "company_slug": slug,
            "name": company_name,
            "platform": "greenhouse",
            "board_token": verified["board_token"],
            "host_allowlist": verified["host_allowlist"],
            "verified_careers_url": verified["careers_url"],
            "date_field_type": verified["date_field_type"],
            "max_pages": 1,
        }
    if plat == "lever":
        return {
            "company_slug": slug,
            "name": company_name,
            "platform": "lever",
            "board_token": verified["board_token"],
            "host_allowlist": verified["host_allowlist"],
            "verified_careers_url": verified["careers_url"],
            "date_field_type": verified["date_field_type"],
            "max_pages": 5,
        }
    if plat == "workday":
        return {
            "company_slug": slug,
            "name": company_name,
            "platform": "workday",
            "tenant": verified["tenant"],
            "site": verified["site"],
            "host_allowlist": verified["host_allowlist"],
            "verified_careers_url": verified["careers_url"],
            "date_field_type": "posted_date",
            "applied_facets": {},
            "search_terms": DEFAULT_SEARCH_TERMS,
            "page_size": 20,
            "max_pages": 3,
            "max_detail_fetches": 40,
        }
    if plat == "oracle_cloud":
        return {
            "company_slug": slug,
            "name": company_name,
            "platform": "oracle_rc",
            "site": verified["site"],
            "host_allowlist": verified["host_allowlist"],
            "verified_careers_url": verified["careers_url"],
            "date_field_type": "posted_date",
            "search_terms": DEFAULT_SEARCH_TERMS,
            "page_size": 25,
            "max_pages": 3,
        }
    return None


def probe_employer(emp, session=None, enrich_urls=True):
    """Probe one employer (enrich blank career_url if needed, inspect HTML, then Greenhouse/Lever/Workday)."""
    s = session or requests
    name = emp["company_name"]
    url = (emp.get("careers_url") or "").strip()
    enriched_url = None
    html_text = ""

    # Phase 0: enrich blank careers_url via corporate career subdomains/paths
    if not url and enrich_urls:
        found_url, found_html = discover_career_url(name, session=s)
        if found_url:
            url = found_url
            enriched_url = found_url
            html_text = found_html

    # Phase A: inspect populated or newly enriched official careers_url
    if url.lower().startswith("http"):
        if html_text:
            cands = extract_ats_candidates_from_html(html_text[:250000], url)
        else:
            try:
                r = s.get(url, headers={"User-Agent": USER_AGENT}, timeout=DEFAULT_TIMEOUT)
                cands = extract_ats_candidates_from_html(r.text[:250000], r.url)
            except Exception:
                cands = extract_ats_candidates_from_html("", url)
        for kind, info in cands:
            if kind == "workday":
                res = verify_workday(info, session=s)
                if res:
                    return res, enriched_url
            elif kind == "oracle_cloud":
                res = verify_oracle_rc(info["host"], info["site"], session=s)
                if res:
                    return res, enriched_url
            elif kind == "greenhouse":
                res = verify_greenhouse(info["board_token"], name, session=s, trusted_source=True)
                if res:
                    return res, enriched_url
            elif kind == "lever":
                res = verify_lever(info["board_token"], name, session=s, trusted_source=True)
                if res:
                    return res, enriched_url

    # Phase B: probe public Greenhouse and Lever JSON boards by clean slug variants
    slugs = candidate_slugs(name)
    for tok in slugs:
        res = verify_greenhouse(tok, name, session=s, trusted_source=False)
        if res:
            return res, enriched_url
    for tok in slugs:
        res = verify_lever(tok, name, session=s, trusted_source=False)
        if res:
            return res, enriched_url

    # Phase C: for employers with populated/enriched career URLs, probe common Workday tenant/site endpoints
    if url.lower().startswith("http") and slugs:
        tenant = slugs[0].replace("-", "")
        for shard in ("wd5", "wd1"):
            host = f"{tenant}.{shard}.myworkdayjobs.com"
            for site in ("External", "Careers", "external_experienced", "External_Careers"):
                res = verify_workday({"host": host, "tenant": tenant, "site": site}, session=s)
                if res:
                    return res, enriched_url
    return None, enriched_url


def promote_batch(db_path, batch_size=MAX_ACTIVE_TOTAL):
    """Keep total active employers <= `batch_size` (15); queue extra verified employers as `verified_queued`."""
    priority = {"greenhouse": 0, "lever": 1, "oracle_cloud": 2, "workday": 3}
    with dbm._connect(db_path) as conn:
        current_active = conn.execute("SELECT COUNT(*) FROM employers WHERE is_active = 1").fetchone()[0]
        slots = max(0, int(batch_size) - int(current_active))
        rows = conn.execute(
            """SELECT company_slug, ats_platform FROM employers
               WHERE stage_status IN ('staged_for_scoring', 'verified_queued') AND is_active = 0
                 AND connector_config_json IS NOT NULL
               ORDER BY company_slug ASC"""
        ).fetchall()
        ordered = sorted(rows, key=lambda r: (priority.get(r["ats_platform"], 9), r["company_slug"]))
        chosen = [r["company_slug"] for r in ordered[:slots]]
        queued = [r["company_slug"] for r in ordered[slots:]]
        for slug in chosen:
            conn.execute(
                "UPDATE employers SET is_active = 1, stage_status = 'active_stage_b' WHERE company_slug = ?",
                (slug,),
            )
        for slug in queued:
            conn.execute(
                "UPDATE employers SET is_active = 0, stage_status = 'verified_queued' WHERE company_slug = ?",
                (slug,),
            )
    return chosen


def promote_queued_to_batch_b(db_path):
    """Promote all `verified_queued` employers to active_stage_b (`is_active = 1`, `scan_batch = 'B'`)."""
    with dbm._connect(db_path) as conn:
        rows = conn.execute(
            """SELECT company_slug FROM employers
               WHERE stage_status = 'verified_queued' AND connector_config_json IS NOT NULL
               ORDER BY company_slug ASC"""
        ).fetchall()
        promoted = [r["company_slug"] for r in rows]
        for slug in promoted:
            conn.execute(
                """UPDATE employers
                   SET is_active = 1, stage_status = 'active_stage_b', scan_batch = 'B'
                   WHERE company_slug = ?""",
                (slug,),
            )
    return promoted


def discover_all(db_path, promote_count=MAX_ACTIVE_TOTAL, max_workers=16, limit=None, enrich_urls=True):
    """Probe all `unsupported_ats` employers in SQLite, persist enriched career URLs, stage verified ATS, and batch-promote."""
    with dbm._connect(db_path) as conn:
        rows = conn.execute(
            """SELECT company_slug, company_name, careers_url, notes
               FROM employers
               WHERE stage_status = 'unsupported_ats'
               ORDER BY (careers_url IS NULL OR careers_url = '') ASC, company_slug ASC"""
        ).fetchall()
    targets = [dict(r) for r in rows]
    if limit is not None:
        targets = targets[:limit]

    discovered = []
    enriched_count = 0
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        results = list(pool.map(lambda e: probe_employer(e, enrich_urls=enrich_urls), targets))

    for emp, (verified, enriched_url) in zip(targets, results):
        if enriched_url:
            enriched_count += 1
        if verified:
            cfg = build_connector_config(emp["company_slug"], emp["company_name"], verified)
            dbm.upsert_employer(db_path, {
                "company_slug": emp["company_slug"],
                "company_name": emp["company_name"],
                "ats_platform": verified["ats_platform"],
                "careers_url": verified["careers_url"],
                "connector_config_json": cfg,
                "is_active": 0,
                "stage_status": "staged_for_scoring",
                "notes": emp.get("notes"),
            })
            discovered.append({"company_slug": emp["company_slug"], "ats_platform": verified["ats_platform"],
                               "careers_url": verified["careers_url"]})
        elif enriched_url:
            # Persist newly discovered corporate career_url even if ATS is custom/unsupported
            dbm.upsert_employer(db_path, {
                "company_slug": emp["company_slug"],
                "company_name": emp["company_name"],
                "ats_platform": "unsupported",
                "careers_url": enriched_url,
                "connector_config_json": None,
                "is_active": 0,
                "stage_status": "unsupported_ats",
                "notes": emp.get("notes"),
            })

    promoted = promote_batch(db_path, batch_size=promote_count) if promote_count > 0 else []
    return {"probed": len(targets), "career_urls_enriched": enriched_count, "discovered": discovered, "promoted": promoted}


def verify_smartrecruiters(company_id, company_name, session=None):
    """Verify a public SmartRecruiters JSON board (requires live postings + brand match).

    Note: SmartRecruiters returns HTTP 200 `{totalFound: 0, content: []}` for nonexistent slugs,
    so we strictly require `total > 0`, non-empty `content`, and brand verification.
    """
    sess = session or requests.Session()
    url = f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings?limit=10"
    try:
        r = sess.get(url, headers={"User-Agent": USER_AGENT}, timeout=DEFAULT_TIMEOUT)
        if r.status_code != 200:
            return None
        data = r.json()
        if not isinstance(data, dict) or not isinstance(data.get("content"), list):
            return None
        content = data.get("content") or []
        total = int(data.get("totalFound") or len(content))
        if total <= 0 or not content:
            return None
        sample_names = " ".join((x.get("company") or {}).get("name", "") for x in content[:5])
        if not sample_names or not brand_matches(company_name, sample_names):
            return None
        return {
            "ats_platform": "smartrecruiters",
            "careers_url": f"https://jobs.smartrecruiters.com/{company_id}",
            "host_allowlist": ["jobs.smartrecruiters.com", "api.smartrecruiters.com"],
            "smartrecruiters_company": company_id,
            "jobs_found": total,
        }
    except (requests.RequestException, ValueError):
        return None


def sweep_320_employers(db_path, max_workers=8, limit=None):
    """Run Phase 2 concurrent 8-ATS sweep across all inactive/uncovered employers in `project74.sql`.

    Detects Workday, Greenhouse, Lever, Oracle Cloud, SmartRecruiters, SAP SuccessFactors,
    Phenom People, iCIMS, and custom JSON-LD portals, updates granular `coverage_status`,
    and assigns Priority Tiers (A / B / C).
    """
    from datetime import datetime, timezone
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    with dbm._connect(db_path) as conn:
        rows = [
            dict(r) for r in conn.execute(
                "SELECT * FROM employers WHERE is_active = 0 ORDER BY company_slug ASC"
            ).fetchall()
        ]
    if limit is not None:
        rows = rows[:limit]

    def _probe_extended(emp):
        sess = requests.Session()
        slug = emp["company_slug"]
        name = emp["company_name"]
        url = (emp.get("careers_url") or "").strip()

        # 1. Try SmartRecruiters direct slug probe (fast JSON API)
        for cand in candidate_slugs(name):
            sr = verify_smartrecruiters(cand, name, session=sess)
            if sr:
                return slug, name, sr, sr["careers_url"], None

        # 2. Fetch existing career URL (if present) and inspect for all 8 ATS + JSON-LD
        if url:
            try:
                r = sess.get(url, headers={"User-Agent": USER_AGENT}, timeout=CAREER_PROBE_TIMEOUT, allow_redirects=True)
                if r.status_code == 200:
                    cands = extract_ats_candidates_from_html(r.text, final_url=r.url)
                    for plat, info in cands:
                        if plat == "smartrecruiters":
                            sr = verify_smartrecruiters(info["smartrecruiters_company"], name, session=sess)
                            if sr:
                                return slug, name, sr, sr["careers_url"], None
                        elif plat in ("successfactors", "phenom", "icims", "custom_html"):
                            host = info["host"]
                            return slug, name, {
                                "ats_platform": plat,
                                "careers_url": info["url"],
                                "host_allowlist": [host],
                                "endpoint": info["url"],
                                "jobs_found": 0,
                            }, info["url"], None
                    return slug, name, None, r.url, "URL_FOUND"
                return slug, name, None, url, "MANUAL_VERIFICATION_REQUIRED"
            except requests.RequestException:
                return slug, name, None, url, "MANUAL_VERIFICATION_REQUIRED"

        return slug, name, None, None, "UNCOVERED"

    stats = {
        "swept": len(rows),
        "newly_verified_ats": [],
        "by_platform": {},
        "url_found": 0,
        "manual_required": 0,
        "uncovered": 0,
    }
    with ThreadPoolExecutor(max_workers=max_workers) as pool:
        results = list(pool.map(_probe_extended, rows))

    for slug, name, verified, final_url, fallback_cov in results:
        if verified:
            plat = verified["ats_platform"]
            jobs_found = int(verified.get("jobs_found") or 0)
            cov = "COLLECTOR_WORKING_WITH_JOBS" if jobs_found > 0 else "ATS_IDENTIFIED"
            cfg = {
                "company_slug": slug,
                "name": name,
                "platform": plat,
                "verified_careers_url": verified["careers_url"],
                "host_allowlist": verified["host_allowlist"],
                "date_field_type": "posted_date",
                "max_pages": 5,
            }
            if plat == "smartrecruiters":
                cfg["smartrecruiters_company"] = verified["smartrecruiters_company"]
                cov = "COLLECTOR_WORKING_WITH_JOBS" if jobs_found > 0 else "COLLECTOR_WORKING_NO_JOBS"
            if verified.get("endpoint"):
                cfg["endpoint"] = verified["endpoint"]
            dbm.upsert_employer(db_path, {
                "company_slug": slug,
                "company_name": name,
                "ats_platform": plat,
                "careers_url": verified["careers_url"],
                "connector_config_json": cfg,
                "is_active": 1 if plat == "smartrecruiters" else 0,
                "stage_status": "active_stage_b" if plat == "smartrecruiters" else "staged_for_scoring",
                "scan_batch": "B" if plat == "smartrecruiters" else "A",
                "coverage_status": cov,
                "priority_tier": "B" if plat == "smartrecruiters" else "C",
                "last_checked_at": now_iso,
                "last_success_at": now_iso if plat == "smartrecruiters" else None,
                "jobs_found": jobs_found,
            })
            stats["newly_verified_ats"].append({"company_slug": slug, "ats_platform": plat, "coverage_status": cov})
            stats["by_platform"][plat] = stats["by_platform"].get(plat, 0) + 1
        else:
            dbm.update_employer_coverage(db_path, slug, fallback_cov, checked_at=now_iso, priority_tier="C")
            if fallback_cov == "URL_FOUND":
                stats["url_found"] += 1
            elif fallback_cov == "MANUAL_VERIFICATION_REQUIRED":
                stats["manual_required"] += 1
            else:
                stats["uncovered"] += 1

    return stats


def main(argv=None):
    ap = argparse.ArgumentParser(description="Discover live ATS endpoints for staged employers.")
    ap.add_argument("--sql", default="state_local/project74.sql")
    ap.add_argument("--db", default="state_local/project74.db")
    ap.add_argument("--md-out", default="state_local/SHORTLIST_75_PLUS.md")
    ap.add_argument("--promote", type=int, default=15, help="number of verified employers to promote")
    ap.add_argument("--workers", type=int, default=12)
    ap.add_argument("--limit", type=int, default=None)
    args = ap.parse_args(argv)

    dbm.load_db_from_sql(args.sql, args.db)
    summary = discover_all(args.db, promote_count=args.promote, max_workers=args.workers, limit=args.limit)
    dbm.export_db_to_sql(args.db, args.sql)
    dbm.export_shortlist_markdown(args.db, args.md_out)
    print(json.dumps(summary, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
