"""Greenhouse public board collector (single-response API; no pagination)."""
import re
from ._http import request_json, CollectorError, result


def _strip_html(s):
    return re.sub(r"\s+", " ", re.sub(r"<[^>]+>", " ", s or "")).strip()


def collect(emp, session=None, sleep=None, title_filter=None, location_filter=None, known_keys=None):
    token = emp.get("board_token") or emp["company_slug"]
    url = f"https://boards-api.greenhouse.io/v1/boards/{token}/jobs?content=true"
    kw = {"session": session}
    if sleep:
        kw["sleep"] = sleep
    try:
        data = request_json("GET", url, **kw)
    except CollectorError as exc:
        return result([], [f"greenhouse:{emp['company_slug']}:{exc}"], True)
    if not isinstance(data, dict) or not isinstance(data.get("jobs"), list):
        return result([], [f"greenhouse:{emp['company_slug']}:unexpected shape"], True)
    jobs = []
    for j in data["jobs"]:
        posted = j.get("first_published") if emp.get("date_field_type") == "posted_date" else None
        jobs.append({
            "company_slug": emp["company_slug"],
            "requisition_id": str(j.get("requisition_id") or j.get("id") or "") or None,
            "title": j.get("title") or "",
            "apply_url": j.get("absolute_url") or "",
            "location_text": (j.get("location") or {}).get("name") or "",
            "country": None,
            "posted_date_raw": posted,
            "description": _strip_html(j.get("content")),
            "status": "open",
        })
    return result(jobs, [], False)
