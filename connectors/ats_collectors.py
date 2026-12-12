"""Concrete collectors for all 8 supported ATS platforms + custom JSON-LD career portals.

Supported platforms:
  1. workday           (wraps scripts.collectors.enterprise_portal)
  2. greenhouse        (wraps scripts.collectors.greenhouse)
  3. lever             (wraps scripts.collectors.lever)
  4. oracle_cloud      (wraps scripts.collectors.enterprise_portal)
  5. smartrecruiters   (public SmartRecruiters JSON API v1)
  6. successfactors    (SAP SuccessFactors public XML/HTML/JSON-LD parser)
  7. phenom            (Phenom People /widgets JSON API & phApp.ddo parser)
  8. icims             (iCIMS public career portal JSON-LD / HTML parser)
  9. custom_html       (generic schema.org JobPosting JSON-LD extractor)
"""
import html as _html
import json
import re
from urllib.parse import urljoin, urlsplit

import requests

from connectors.base import BaseCollector, CollectorOutcome, register_collector
from scripts.collectors import enterprise_portal, greenhouse, lever
from scripts.collectors._http import CollectorError, request_json

_HEADERS = {
    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) Project74-Discovery/2.0",
    "Accept": "application/json, text/html;q=0.9, */*;q=0.8",
}


def _strip_html(raw):
    if not raw:
        return ""
    text = re.sub(r"<[^>]+>", " ", str(raw))
    return re.sub(r"\s+", " ", _html.unescape(text)).strip()


def _extract_jsonld_job_postings(html_text, base_url=""):
    """Extract schema.org JobPosting objects from <script type='application/ld+json'> blocks."""
    out = []
    for block in re.findall(
        r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
        html_text or "",
        flags=re.I | re.S,
    ):
        try:
            data = json.loads(block.strip())
        except ValueError:
            continue
        items = data if isinstance(data, list) else [data]
        for obj in items:
            if not isinstance(obj, dict):
                continue
            graph = obj.get("@graph")
            candidates = graph if isinstance(graph, list) else [obj]
            for c in candidates:
                if not isinstance(c, dict):
                    continue
                t = c.get("@type")
                if t == "JobPosting" or (isinstance(t, list) and "JobPosting" in t):
                    loc_text = ""
                    country = None
                    jl = c.get("jobLocation")
                    if isinstance(jl, list) and jl:
                        jl = jl[0]
                    if isinstance(jl, dict):
                        addr = jl.get("address") or {}
                        if isinstance(addr, dict):
                            parts = [addr.get("addressLocality"), addr.get("addressRegion"), addr.get("addressCountry")]
                            loc_text = ", ".join(str(p) for p in parts if p)
                            ac = addr.get("addressCountry")
                            if isinstance(ac, dict):
                                country = ac.get("name")
                            elif ac:
                                country = str(ac)
                        elif isinstance(addr, str):
                            loc_text = addr
                    ident = c.get("identifier")
                    req_id = ident.get("value") if isinstance(ident, dict) else (str(ident) if ident else None)
                    apply_url = c.get("url") or c.get("sameAs") or base_url
                    if apply_url and base_url:
                        apply_url = urljoin(base_url, str(apply_url))
                    out.append({
                        "requisition_id": req_id,
                        "title": _strip_html(c.get("title")),
                        "apply_url": apply_url,
                        "location_text": loc_text,
                        "country": country,
                        "posted_date_raw": c.get("datePosted"),
                        "description": _strip_html(c.get("description")),
                        "status": "open",
                        "source_channel": "channel_b_direct",
                    })
    return out


# ------------------------------------------------------------------ 1-4: Existing Proven Collectors
class WorkdayCollector(BaseCollector):
    platform = "workday"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        jobs, inc, errs = enterprise_portal.collect(emp, session=session, title_filter=title_filter, seen_keys=seen_keys)
        for j in jobs:
            j.setdefault("source_channel", "channel_b_direct")
        return CollectorOutcome(jobs=jobs, incomplete=inc, errors=errs)


class OracleCloudCollector(BaseCollector):
    platform = "oracle_cloud"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        cfg = dict(emp)
        cfg["platform"] = "oracle_rc"
        jobs, inc, errs = enterprise_portal.collect(cfg, session=session, title_filter=title_filter, seen_keys=seen_keys)
        for j in jobs:
            j.setdefault("source_channel", "channel_b_direct")
        return CollectorOutcome(jobs=jobs, incomplete=inc, errors=errs)


class GreenhouseCollector(BaseCollector):
    platform = "greenhouse"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        jobs, inc, errs = greenhouse.collect(emp, session=session)
        for j in jobs:
            j.setdefault("source_channel", "channel_b_direct")
        return CollectorOutcome(jobs=jobs, incomplete=inc, errors=errs)


class LeverCollector(BaseCollector):
    platform = "lever"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        jobs, inc, errs = lever.collect(emp, session=session)
        for j in jobs:
            j.setdefault("source_channel", "channel_b_direct")
        return CollectorOutcome(jobs=jobs, incomplete=inc, errors=errs)


# ------------------------------------------------------------------ 5: SmartRecruiters
class SmartRecruitersCollector(BaseCollector):
    platform = "smartrecruiters"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        sess = session or requests.Session()
        company_id = emp.get("smartrecruiters_company") or emp.get("board_token")
        if not company_id:
            url = emp.get("verified_careers_url") or emp.get("careers_url") or ""
            m = re.search(r"smartrecruiters\.com/([^/?#]+)", url, re.I)
            company_id = m.group(1) if m else emp.get("company_slug", "")
        max_pages = int(emp.get("max_pages", 5))
        limit = 100
        jobs, errors, incomplete = [], [], False
        for page in range(max_pages):
            offset = page * limit
            api_url = f"https://api.smartrecruiters.com/v1/companies/{company_id}/postings?limit={limit}&offset={offset}"
            try:
                data = request_json("GET", api_url, session=sess)
            except CollectorError as exc:
                errors.append(f"smartrecruiters page {page}: {exc}")
                incomplete = True
                break
            content = data.get("content") if isinstance(data, dict) else None
            if not isinstance(content, list):
                errors.append("smartrecruiters malformed response")
                incomplete = True
                break
            for item in content:
                title = item.get("name") or ""
                if title_filter and not title_filter(title):
                    continue
                loc = item.get("location") or {}
                city = loc.get("city") or ""
                region = loc.get("region") or ""
                country = loc.get("country") or ""
                loc_text = ", ".join(p for p in (city, region, country) if p)
                pid = str(item.get("id") or "")
                apply_url = f"https://jobs.smartrecruiters.com/{company_id}/{pid}" if pid else (emp.get("verified_careers_url") or "")
                jobs.append({
                    "requisition_id": item.get("refNumber") or pid or None,
                    "title": title,
                    "apply_url": apply_url,
                    "location_text": loc_text,
                    "country": "India" if country.lower() in ("in", "india") else (country or None),
                    "posted_date_raw": item.get("releasedDate"),
                    "description": _strip_html((item.get("jobAd") or {}).get("sections", {}).get("jobDescription", {}).get("text", "")),
                    "status": "open",
                    "detail_verified": True,
                    "source_channel": "channel_b_direct",
                })
            total = int(data.get("totalFound") or 0)
            if len(content) < limit or offset + len(content) >= total:
                break
            if page == max_pages - 1:
                incomplete = True
                errors.append("max_pages cap reached")
        return CollectorOutcome(jobs=jobs, incomplete=incomplete, errors=errors)


# ------------------------------------------------------------------ 6: SAP SuccessFactors
class SuccessFactorsCollector(BaseCollector):
    platform = "successfactors"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        sess = session or requests.Session()
        base_url = emp.get("endpoint") or emp.get("verified_careers_url") or emp.get("careers_url") or ""
        if not base_url:
            return CollectorOutcome(jobs=[], incomplete=True, errors=["missing successfactors url"])
        try:
            r = sess.get(base_url, headers=_HEADERS, timeout=15)
            if r.status_code != 200:
                return CollectorOutcome(jobs=[], incomplete=True, errors=[f"successfactors HTTP {r.status_code}"])
            html_text = r.text
        except requests.RequestException as exc:
            return CollectorOutcome(jobs=[], incomplete=True, errors=[f"successfactors error: {exc}"])

        jobs = _extract_jsonld_job_postings(html_text, base_url=base_url)
        if not jobs:
            # Parse standard SuccessFactors /job/<slug>/<id>/ links
            seen_hrefs = set()
            for href, raw_title in re.findall(
                r'<a[^>]+href=["\']([^"\']*/job/[^"\']+)["\'][^>]*>(.*?)</a>',
                html_text,
                flags=re.I | re.S,
            ):
                title = _strip_html(raw_title)
                if not title or len(title) < 4:
                    continue
                full_url = urljoin(base_url, href)
                if full_url in seen_hrefs:
                    continue
                seen_hrefs.add(full_url)
                if title_filter and not title_filter(title):
                    continue
                m_id = re.search(r"/(\d+)/?(?:\?|$)", full_url)
                jobs.append({
                    "requisition_id": m_id.group(1) if m_id else None,
                    "title": title,
                    "apply_url": full_url,
                    "location_text": "",
                    "country": None,
                    "posted_date_raw": None,
                    "description": "",
                    "status": "open",
                    "source_channel": "channel_b_direct",
                })
        if title_filter:
            jobs = [j for j in jobs if title_filter(j.get("title", ""))]
        return CollectorOutcome(jobs=jobs, incomplete=False, errors=[])


# ------------------------------------------------------------------ 7: Phenom People
class PhenomCollector(BaseCollector):
    platform = "phenom"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        sess = session or requests.Session()
        base_url = emp.get("endpoint") or emp.get("verified_careers_url") or emp.get("careers_url") or ""
        if not base_url:
            return CollectorOutcome(jobs=[], incomplete=True, errors=["missing phenom url"])
        sp = urlsplit(base_url)
        widgets_url = f"{sp.scheme}://{sp.netloc}/widgets"
        jobs, errors = [], []
        # Try Phenom /widgets JSON search API first
        payload = {
            "lang": "en_global",
            "deviceType": "desktop",
            "country": "global",
            "pageName": "search-results",
            "ddoKey": "eagerLoadRefineSearch",
            "sortBy": "",
            "subsearch": "",
            "from": 0,
            "jobs": True,
            "counts": True,
            "all_fields": ["country", "city", "category"],
            "size": 50,
            "clearAll": False,
            "jdsource": "facets",
            "isSliderEnable": False,
            "keywords": "Business Analyst",
            "global": True,
            "selected_fields": {"country": ["India"]},
        }
        try:
            r = sess.post(widgets_url, json=payload, headers=_HEADERS, timeout=15)
            if r.status_code == 200:
                data = r.json()
                raw_jobs = (
                    ((data.get("eagerLoadRefineSearch") or {}).get("data") or {}).get("jobs")
                    or []
                )
                for item in raw_jobs:
                    title = item.get("title") or ""
                    if title_filter and not title_filter(title):
                        continue
                    req_id = item.get("reqId") or item.get("jobId")
                    apply_url = item.get("applyUrl") or (
                        f"{sp.scheme}://{sp.netloc}/global/en/job/{item.get('jobId')}" if item.get("jobId") else base_url
                    )
                    city = item.get("city") or ""
                    country = item.get("country") or ""
                    loc_text = item.get("location") or ", ".join(p for p in (city, country) if p)
                    jobs.append({
                        "requisition_id": str(req_id) if req_id else None,
                        "title": title,
                        "apply_url": apply_url,
                        "location_text": loc_text,
                        "country": country or None,
                        "posted_date_raw": item.get("postedDate"),
                        "description": _strip_html(item.get("descriptionTeaser") or item.get("description") or ""),
                        "status": "open",
                        "detail_verified": True,
                        "source_channel": "channel_b_direct",
                    })
                return CollectorOutcome(jobs=jobs, incomplete=False, errors=[])
        except (requests.RequestException, ValueError) as exc:
            errors.append(f"phenom widgets fallback: {exc}")

        # Fallback: GET HTML and parse JSON-LD JobPostings
        try:
            r = sess.get(base_url, headers=_HEADERS, timeout=15)
            if r.status_code == 200:
                jobs = _extract_jsonld_job_postings(r.text, base_url=base_url)
                if title_filter:
                    jobs = [j for j in jobs if title_filter(j.get("title", ""))]
                return CollectorOutcome(jobs=jobs, incomplete=False, errors=[])
            errors.append(f"phenom HTTP {r.status_code}")
        except requests.RequestException as exc:
            errors.append(f"phenom error: {exc}")
        return CollectorOutcome(jobs=[], incomplete=True, errors=errors)


# ------------------------------------------------------------------ 8: iCIMS
class IcimsCollector(BaseCollector):
    platform = "icims"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        sess = session or requests.Session()
        base_url = emp.get("endpoint") or emp.get("verified_careers_url") or emp.get("careers_url") or ""
        if not base_url:
            return CollectorOutcome(jobs=[], incomplete=True, errors=["missing icims url"])
        search_url = base_url
        if "in_iframe=" not in search_url and "/jobs/search" not in search_url:
            sp = urlsplit(base_url)
            search_url = f"{sp.scheme}://{sp.netloc}/jobs/search?ss=1&in_iframe=1"
        try:
            r = sess.get(search_url, headers=_HEADERS, timeout=15)
            if r.status_code != 200:
                return CollectorOutcome(jobs=[], incomplete=True, errors=[f"icims HTTP {r.status_code}"])
            html_text = r.text
        except requests.RequestException as exc:
            return CollectorOutcome(jobs=[], incomplete=True, errors=[f"icims error: {exc}"])

        jobs = _extract_jsonld_job_postings(html_text, base_url=search_url)
        if not jobs:
            seen_hrefs = set()
            for href, raw_title in re.findall(
                r'<a[^>]+href=["\']([^"\']*/jobs/\d+/[^"\']+)["\'][^>]*>(.*?)</a>',
                html_text,
                flags=re.I | re.S,
            ):
                title = _strip_html(raw_title)
                if not title or len(title) < 4:
                    continue
                full_url = urljoin(search_url, href)
                if full_url in seen_hrefs:
                    continue
                seen_hrefs.add(full_url)
                if title_filter and not title_filter(title):
                    continue
                m_id = re.search(r"/jobs/(\d+)/", full_url)
                jobs.append({
                    "requisition_id": m_id.group(1) if m_id else None,
                    "title": title,
                    "apply_url": full_url,
                    "location_text": "",
                    "country": None,
                    "posted_date_raw": None,
                    "description": "",
                    "status": "open",
                    "source_channel": "channel_b_direct",
                })
        if title_filter:
            jobs = [j for j in jobs if title_filter(j.get("title", ""))]
        return CollectorOutcome(jobs=jobs, incomplete=False, errors=[])


# ------------------------------------------------------------------ 9: Custom Career-Page Parser (JSON-LD)
class CustomHtmlCollector(BaseCollector):
    platform = "custom_html"

    def collect(self, emp, session=None, title_filter=None, seen_keys=None):
        sess = session or requests.Session()
        base_url = emp.get("endpoint") or emp.get("verified_careers_url") or emp.get("careers_url") or ""
        if not base_url:
            return CollectorOutcome(jobs=[], incomplete=True, errors=["missing custom_html url"])
        try:
            r = sess.get(base_url, headers=_HEADERS, timeout=15)
            if r.status_code != 200:
                return CollectorOutcome(jobs=[], incomplete=True, errors=[f"custom_html HTTP {r.status_code}"])
            jobs = _extract_jsonld_job_postings(r.text, base_url=base_url)
        except requests.RequestException as exc:
            return CollectorOutcome(jobs=[], incomplete=True, errors=[f"custom_html error: {exc}"])
        if title_filter:
            jobs = [j for j in jobs if title_filter(j.get("title", ""))]
        return CollectorOutcome(jobs=jobs, incomplete=False, errors=[])


# Register all 8 ATS platforms + custom_html
for _cls in (
    WorkdayCollector,
    GreenhouseCollector,
    LeverCollector,
    OracleCloudCollector,
    SmartRecruitersCollector,
    SuccessFactorsCollector,
    PhenomCollector,
    IcimsCollector,
    CustomHtmlCollector,
):
    register_collector(_cls.platform, _cls())
