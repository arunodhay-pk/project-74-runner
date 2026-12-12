"""Enterprise portal collector: Workday CXS and Oracle Recruiting Cloud (public candidate endpoints).

Narrowing strategy (keeps pagination small and complete):
  * API-level location facets where the portal supports them (Workday country / office facet,
    Oracle locationId).
  * One search per role term (`search_terms`), de-duplicated across terms.
  * Early stop when a results page contains zero role-relevant titles (relevance exhausted).
  * List-level region pre-filter BEFORE spending detail fetches (never used to confirm India).
Any page failure, page cap hit or detail cap hit => SCAN_INCOMPLETE. Errors are isolated per employer."""
import random
import re
import time
from ._http import request_json, CollectorError, result

WORKDAY_PACE_MIN = 0.8
WORKDAY_PACE_MAX = 1.5


def _kw(session, sleep):
    kw = {"session": session}
    if sleep:
        kw["sleep"] = sleep
    return kw


def _resolve_workday_location_facet(emp, base, kw):
    """Find facet value ids (e.g. South-India offices) at runtime. Returns (applied_facets_dict, error|None)."""
    spec = emp["location_facet"]
    try:
        data = request_json("POST", f"{base}/jobs", json={"appliedFacets": {}, "limit": 1, "offset": 0,
                                                          "searchText": ""}, **kw)
    except CollectorError as exc:
        return {}, f"location facet lookup failed: {exc}"
    needles = [n.lower() for n in spec["name_contains_any"]]
    must = spec.get("name_must_contain", "").lower()
    ids = []

    def walk(items):
        for f in items or []:
            if f.get("facetParameter") == spec["param"] and "values" in f:
                for v in f["values"]:
                    d = str(v.get("descriptor", "")).lower()
                    if (not must or must in d) and any(n in d for n in needles):
                        ids.append(v["id"])
            if "values" in f:
                walk([x for x in f["values"] if isinstance(x, dict) and "values" in x])
    for f in (data or {}).get("facets", []):
        walk([f])
        for v in f.get("values", []):
            if isinstance(v, dict) and v.get("facetParameter") == spec["param"]:
                for w in v.get("values", []):
                    d = str(w.get("descriptor", "")).lower()
                    if (not must or must in d) and any(n in d for n in needles) and w["id"] not in ids:
                        ids.append(w["id"])
    if not ids:
        return {}, "location facet resolved no ids"
    return {spec["param"]: sorted(set(ids))}, None


def _collect_workday(emp, session, sleep, title_filter=None, location_filter=None, known_keys=None):
    host = emp["host_allowlist"][0]
    base = f"https://{host}/wday/cxs/{emp['tenant']}/{emp['site']}"
    size = int(emp.get("page_size", 20))
    max_pages = int(emp.get("max_pages", 5))          # per search term
    max_details = int(emp.get("max_detail_fetches", 40))  # per employer
    terms = emp.get("search_terms") or [emp.get("search_text", "")]
    kw = _kw(session, sleep)
    pace_sleep = sleep or time.sleep
    req_count = 0

    def pace():
        nonlocal req_count
        if req_count > 0:
            pace_sleep(random.uniform(WORKDAY_PACE_MIN, WORKDAY_PACE_MAX))
        req_count += 1

    jobs, errors, incomplete = [], [], False
    facets = dict(emp.get("applied_facets") or {})
    if emp.get("location_facet"):
        pace()
        extra, err = _resolve_workday_location_facet(emp, base, kw)
        facets.update(extra)
        if err:
            incomplete = True
            errors.append(f"workday:{emp['company_slug']}:{err}")
    seen, details = set(), 0
    detail_rate_limited = False
    for term in terms:
        if detail_rate_limited:
            break
        offset, pages, total = 0, 0, None
        while True:
            if pages >= max_pages:
                incomplete = True
                errors.append(f"workday:{emp['company_slug']}:max_pages cap hit (term '{term}')")
                break
            body = {"appliedFacets": facets, "limit": size, "offset": offset, "searchText": term}
            try:
                pace()
                data = request_json("POST", f"{base}/jobs", json=body, **kw)
            except CollectorError as exc:
                incomplete = True
                errors.append(f"workday:{emp['company_slug']}:term '{term}' page {pages}:{exc}")
                break
            pages += 1
            postings = data.get("jobPostings") if isinstance(data, dict) else None
            if not isinstance(postings, list):
                incomplete = True
                errors.append(f"workday:{emp['company_slug']}:unexpected shape")
                break
            if total is None and isinstance(data.get("total"), int):
                total = data["total"]
            relevant_on_page = 0
            for p in postings:
                title = p.get("title") or ""
                if title_filter and not title_filter(title):
                    continue
                relevant_on_page += 1
                path = p.get("externalPath") or ""
                if path in seen:
                    continue
                seen.add(path)
                bullets = p.get("bulletFields") or []
                req_id = (bullets or [None])[0]
                if known_keys and req_id and f"{emp['company_slug']}::{str(req_id).strip()}" in known_keys:
                    continue  # already in seen_jobs.json -> skip detail GET completely
                loc_text = p.get("locationsText") or (bullets[1] if len(bullets) > 1 else "")
                if location_filter and not location_filter(loc_text):
                    continue  # region gate BEFORE detail fetch
                rec = {
                    "company_slug": emp["company_slug"],
                    "requisition_id": req_id,
                    "title": title,
                    "apply_url": f"https://{host}/{emp['site']}{path}" if path else "",
                    # fallback only; city-only text never confirms India (Gate 4 needs country context)
                    "location_text": loc_text,
                    "country": None,
                    "posted_date_raw": p.get("postedOn"),
                    "description": "",
                    "status": "open",
                    "detail_verified": False,
                }
                if path and details < max_details:
                    if detail_rate_limited:
                        break
                    details += 1
                    try:
                        pace()
                        d = request_json("GET", f"{base}{path}", **kw)
                        info = (d or {}).get("jobPostingInfo") or {}
                        rec["posted_date_raw"] = info.get("startDate") or info.get("postedOn") or rec["posted_date_raw"]
                        rec["requisition_id"] = info.get("jobReqId") or rec["requisition_id"]
                        rec["country"] = (info.get("country") or {}).get("descriptor")
                        rec["location_text"] = info.get("location") or rec["location_text"]
                        rec["apply_url"] = info.get("externalUrl") or rec["apply_url"]
                        rec["description"] = re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", info.get("jobDescription") or "")).strip()
                        rec["detail_verified"] = True
                    except CollectorError as exc:
                        # NEVER emit stripped skeleton record on detail failure; preserve existing state
                        incomplete = True
                        errors.append(f"workday:{emp['company_slug']}:detail:{exc}")
                        if "429" in str(exc):
                            detail_rate_limited = True
                            break  # fail fast: stop further detail calls for this employer on this run
                        continue
                elif path:
                    # NEVER emit stripped skeleton record on detail cap hit; preserve existing state
                    incomplete = True
                    errors.append(f"workday:{emp['company_slug']}:detail cap hit")
                    continue
                jobs.append(rec)
            if detail_rate_limited:
                break
            offset += size
            if not postings or (total is not None and offset >= total):
                break
            if title_filter and relevant_on_page == 0:
                break  # relevance exhausted for this term (not an error)
    return result(jobs, errors, incomplete)


def _collect_oracle(emp, session, sleep, title_filter=None, location_filter=None):
    host = emp["host_allowlist"][0]
    size = int(emp.get("page_size", 25))
    max_pages = int(emp.get("max_pages", 10))
    terms = emp.get("search_terms") or [emp.get("search_text", "")]
    kw = _kw(session, sleep)
    jobs, errors, incomplete, seen = [], [], False, set()
    loc = f"locationId={emp['location_id']}," if emp.get("location_id") else ""
    for term in terms:
        offset, pages = 0, 0
        while True:
            if pages >= max_pages:
                incomplete = True
                errors.append(f"oracle_rc:{emp['company_slug']}:max_pages cap hit (term '{term}')")
                break
            finder = (f"findReqs;siteNumber={emp['site']},{loc}limit={size},offset={offset},"
                      f"keyword={term},sortBy=POSTING_DATES_DESC")
            try:
                data = request_json(
                    "GET", f"https://{host}/hcmRestApi/resources/latest/recruitingCEJobRequisitions",
                    params={"onlyData": "true", "expand": "requisitionList.secondaryLocations", "finder": finder}, **kw)
            except CollectorError as exc:
                incomplete = True
                errors.append(f"oracle_rc:{emp['company_slug']}:term '{term}' page {pages}:{exc}")
                break
            pages += 1
            try:
                item = data["items"][0]
                reqs = item["requisitionList"]
                total = int(item.get("TotalJobsCount") or 0)
            except (KeyError, IndexError, TypeError, ValueError):
                incomplete = True
                errors.append(f"oracle_rc:{emp['company_slug']}:unexpected shape")
                break
            relevant = 0
            for r in reqs:
                if title_filter and not title_filter(r.get("Title") or ""):
                    continue
                relevant += 1
                rid = str(r.get("Id") or "")
                if rid in seen:
                    continue
                seen.add(rid)
                jobs.append({
                    "company_slug": emp["company_slug"],
                    "requisition_id": rid or None,
                    "title": r.get("Title") or "",
                    "apply_url": f"https://{host}/hcmUI/CandidateExperience/en/sites/{emp['site']}/job/{rid}" if rid else "",
                    "location_text": r.get("PrimaryLocation") or "",
                    "country": r.get("PrimaryLocationCountry"),
                    "posted_date_raw": r.get("PostedDate"),
                    "description": r.get("ShortDescriptionStr") or "",
                    "status": "open",
                })
            offset += size
            if not reqs or offset >= total:
                break
            if title_filter and relevant == 0:
                break
    return result(jobs, errors, incomplete)


def collect(emp, session=None, sleep=None, title_filter=None, location_filter=None, known_keys=None):
    if emp["platform"] == "workday":
        return _collect_workday(emp, session, sleep, title_filter, location_filter, known_keys)
    if emp["platform"] == "oracle_rc":
        return _collect_oracle(emp, session, sleep, title_filter, location_filter)
    return result([], [f"unsupported platform {emp['platform']}"], True)
