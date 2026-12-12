"""Lever public postings collector with paginated skip/limit and safety cap."""
import re
from datetime import datetime, timezone
from ._http import request_json, CollectorError, result

PAGE = 100


def collect(emp, session=None, sleep=None, title_filter=None, location_filter=None, known_keys=None):
    slug = emp.get("board_token") or emp["company_slug"]
    max_pages = int(emp.get("max_pages", 10))
    kw = {"session": session}
    if sleep:
        kw["sleep"] = sleep
    jobs, errors, incomplete = [], [], False
    skip, pages = 0, 0
    while True:
        if pages >= max_pages:
            incomplete = True
            errors.append(f"lever:{slug}:max_pages cap hit")
            break
        url = f"https://api.lever.co/v0/postings/{slug}?mode=json&skip={skip}&limit={PAGE}"
        try:
            data = request_json("GET", url, **kw)
        except CollectorError as exc:
            incomplete = True
            errors.append(f"lever:{slug}:page {pages}:{exc}")
            break
        pages += 1
        if not isinstance(data, list):
            incomplete = True
            errors.append(f"lever:{slug}:unexpected shape")
            break
        for j in data:
            posted = None
            if emp.get("date_field_type") == "posted_date" and isinstance(j.get("createdAt"), (int, float)):
                posted = datetime.fromtimestamp(j["createdAt"] / 1000, tz=timezone.utc).date().isoformat()
            cats = j.get("categories") or {}
            jobs.append({
                "company_slug": emp["company_slug"],
                "requisition_id": str(j.get("id") or "") or None,
                "title": j.get("text") or "",
                "apply_url": j.get("hostedUrl") or "",
                "location_text": cats.get("location") or "",
                "country": j.get("country"),
                "posted_date_raw": posted,
                "description": re.sub(r"\s+", " ", j.get("descriptionPlain") or "").strip(),
                "status": "open",
            })
        if len(data) < PAGE:
            break
        skip += PAGE
    return result(jobs, errors, incomplete)
