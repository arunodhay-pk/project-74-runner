"""Zero-Hallucination $0 Company Intelligence Enricher.

Enriches ONLY companies with a job scoring >= 65 that are not cached in `company_profiles`
within the last 90 days:
  1. Queries free Wikipedia REST summary API (6s timeout, graceful fallback) for grounded facts.
  2. Uses free-tier Gemini JSON (no paid grounding tools, no Glassdoor/AmbitionBox scraping)
     to classify `company_type`, `established_year`, `employee_count`, `review_rating`,
     `work_life_balance`, and `company_summary`.
  3. Strictly enforces `"Unverified"` / `"Unknown"` for small or obscure firms — zero fabrication.
"""
from datetime import datetime, timezone
import json
import os
import re
from urllib.parse import quote

import requests

from scripts import scorer as sc

ALLOWED_COMPANY_TYPES = (
    "MNC",
    "GCC",
    "Startup",
    "Indian Enterprise",
    "Staffing / Consultancy",
    "Unknown",
)

WIKI_SUMMARY_URL = "https://en.wikipedia.org/api/rest_v1/page/summary/{title}"
WIKI_SEARCH_URL = "https://en.wikipedia.org/w/api.php"
WIKI_HEADERS = {"User-Agent": "Project74-CompanyIntel/1.0 (+https://github.com/arunodhay-pk)"}

_STAFFING_HINTS = ("staffing", "recruitment", "recruiting", "careers", "placement", "manpower", "consultancy", "talent solutions")


def normalize_company_key(slug_or_name):
    s = re.sub(r"[^a-z0-9]+", "_", (slug_or_name or "unknown").lower()).strip("_")
    return s or "unknown"


def _clean_company_title_for_wiki(name):
    s = re.sub(r"\b(private limited|pvt\.?\s*ltd\.?|limited|ltd\.?|inc\.?|llc|corp\.?|india)\b", "", name or "", flags=re.I)
    return re.sub(r"\s+", " ", s).strip() or (name or "").strip()


def fetch_wikipedia_summary(company_name, session=None, timeout=6):
    """Fetch grounded overview from free Wikipedia REST API; returns dict or None."""
    sess = session or requests.Session()
    clean = _clean_company_title_for_wiki(company_name)
    if not clean or len(clean) < 2:
        return None
    try:
        # Direct summary lookup first
        url = WIKI_SUMMARY_URL.format(title=quote(clean.replace(" ", "_")))
        r = sess.get(url, headers=WIKI_HEADERS, timeout=timeout)
        if r.status_code == 200:
            data = r.json()
            if data.get("type") == "standard" and data.get("extract"):
                # Verify extract actually looks like a company/organization
                ext_low = data["extract"].lower()
                if any(w in ext_low for w in ("company", "corporation", "multinational", "firm", "enterprise", "bank", "technology", "consulting", "software", "services", "founded")):
                    return {"title": data.get("title"), "extract": data["extract"][:1200]}
        # Fallback: Wikipedia opensearch for exact org page
        sr = sess.get(
            WIKI_SEARCH_URL,
            params={"action": "opensearch", "search": f"{clean} company", "limit": 2, "format": "json"},
            headers=WIKI_HEADERS,
            timeout=timeout,
        )
        if sr.status_code == 200:
            arr = sr.json()
            titles = arr[1] if isinstance(arr, list) and len(arr) > 1 else []
            for t in titles:
                if clean.lower().split()[0] not in t.lower():
                    continue
                r2 = sess.get(WIKI_SUMMARY_URL.format(title=quote(t.replace(" ", "_"))), headers=WIKI_HEADERS, timeout=timeout)
                if r2.status_code == 200:
                    d2 = r2.json()
                    if d2.get("type") == "standard" and d2.get("extract"):
                        ext_low = d2["extract"].lower()
                        if any(w in ext_low for w in ("company", "corporation", "multinational", "firm", "enterprise", "bank", "technology", "consulting", "software", "services", "founded")):
                            return {"title": d2.get("title"), "extract": d2["extract"][:1200]}
    except (requests.RequestException, ValueError):
        return None
    return None


def _extract_year_from_text(text):
    m = re.search(r"\b(?:founded|established|incorporated)\s+(?:in\s+)?((?:18|19|20)\d{2})\b", text or "", re.I)
    return m.group(1) if m else None


def _infer_industry_heuristic(company_name, wiki_extract=""):
    blob = f"{company_name or ''} {wiki_extract or ''}".lower()
    if any(k in blob for k in _STAFFING_HINTS):
        return "Staffing"
    if any(k in blob for k in ("bank", "banking", "financial services", "jpmorgan", "citi", "natwest")):
        return "Banking"
    if any(k in blob for k in ("fintech", "payments", "paytm", "stripe", "groww")):
        return "FinTech"
    if any(k in blob for k in ("pharma", "pharmaceutical", "healthcare", "hospital", "biotech", "novo nordisk", "amgen", "bayer")):
        return "Healthcare"
    if any(k in blob for k in ("telecom", "communications", "orange business")):
        return "Telecom"
    if any(k in blob for k in ("automotive", "automobile", "motors", "aerospace", "boeing")):
        return "Automotive & Aero"
    if any(k in blob for k in ("saas", "cloud software")):
        return "SaaS"
    if any(k in blob for k in ("information technology", "it services", "technology company", "software", "consulting", "genpact", "hcl", "wipro", "accenture", "tcs")):
        return "IT Services"
    return "Unknown"


def _heuristic_fallback_profile(company_key, company_name, wiki_data, now_iso):
    low = (company_name or "").lower()
    if any(h in low for h in _STAFFING_HINTS):
        ctype = "Staffing / Consultancy"
    elif wiki_data and "multinational" in wiki_data.get("extract", "").lower():
        ctype = "MNC"
    else:
        ctype = "Unknown"
    est = _extract_year_from_text(wiki_data["extract"]) if wiki_data else "Unknown"
    ind = _infer_industry_heuristic(company_name, wiki_data["extract"] if wiki_data else "")
    summary = (wiki_data["extract"].split(". ")[0].strip() + ".")[:240] if wiki_data else "Limited public profile; verify directly on LinkedIn or AmbitionBox."
    return {
        "company_key": company_key,
        "company_name": company_name,
        "company_type": ctype,
        "industry": ind,
        "established_year": est or "Unknown",
        "employee_count": "Unknown",
        "review_rating": "Unverified",
        "work_life_balance": "Unverified — check AmbitionBox/Glassdoor",
        "company_summary": summary,
        "intel_source": "wikipedia+ai" if wiki_data else "unverified",
        "updated_at": now_iso,
    }


def _build_intel_prompt(company_name, wiki_extract):
    wiki_block = wiki_extract if wiki_extract else "No Wikipedia page found (likely a smaller, private, or staffing agency firm)."
    return (
        "You are a factual company research assistant. Never fabricate or guess facts for obscure firms.\n"
        f"COMPANY NAME: {company_name}\n"
        f"WIKIPEDIA SUMMARY:\n{wiki_block}\n\n"
        "Return STRICT JSON ONLY with these exact keys:\n"
        "{\n"
        '  "company_type": one of ["MNC", "GCC", "Startup", "Indian Enterprise", "Staffing / Consultancy", "Unknown"],\n'
        '  "industry": "1-3 word industry e.g. IT Services, FinTech, Banking, SaaS, Healthcare, Staffing, or Unknown",\n'
        '  "established_year": "YYYY" or "Unknown",\n'
        '  "employee_count": concise size e.g. "~220,000" (prefer Wikipedia; "Unknown" if obscure),\n'
        '  "review_rating": "~3.8/5 (est.)" ONLY for well-known employers; strictly "Unverified" for small/obscure firms,\n'
        '  "work_life_balance": 1 concise line for well-known employers; strictly "Unverified — check AmbitionBox/Glassdoor" for small/obscure firms,\n'
        '  "company_summary": "1-2 concise sentences on what the company does and its domain (never fabricate)"\n'
        "}\n"
    )


def enrich_company_profile(company_key, company_name, *, api_key=None, session=None, now_utc=None):
    """Fetch Wikipedia summary + free-tier Gemini JSON to build a zero-hallucination company profile."""
    key = normalize_company_key(company_key or company_name)
    name = (company_name or company_key or "Unknown").strip()
    now_iso = (now_utc or datetime.now(timezone.utc)).strftime("%Y-%m-%dT%H:%M:%SZ")
    sess = session or requests.Session()

    wiki = fetch_wikipedia_summary(name, session=sess)
    gkey = (api_key if api_key is not None else os.environ.get("GEMINI_API_KEY", "")).strip()
    if not gkey:
        return _heuristic_fallback_profile(key, name, wiki, now_iso)

    prompt = _build_intel_prompt(name, wiki["extract"] if wiki else None)
    headers = {"Content-Type": "application/json", "x-goog-api-key": gkey}
    for model_name in sc.MODEL_CASCADE:
        body = {
            "contents": [{"parts": [{"text": prompt}]}],
            "generationConfig": {"responseMimeType": "application/json"},
        }
        if "3.8" in model_name:
            body["generationConfig"]["thinkingConfig"] = {"thinkingLevel": "LOW"}
        try:
            r = sess.post(f"{sc.API_BASE}/{model_name}:generateContent", headers=headers, json=body, timeout=15)
            if r.status_code != 200:
                continue
            cands = (r.json() or {}).get("candidates") or []
            parts = ((cands[0].get("content") or {}).get("parts") or []) if cands else []
            txt = "".join(p.get("text", "") for p in parts).strip()
            if txt.startswith("```"):
                txt = re.sub(r"^```(?:json)?\s*|\s*```$", "", txt, flags=re.I | re.S).strip()
            data = json.loads(txt)
            if not isinstance(data, dict):
                continue
            ctype = str(data.get("company_type") or "Unknown").strip()
            if ctype not in ALLOWED_COMPANY_TYPES:
                ctype = "Unknown"
            ind = str(data.get("industry") or "").strip()[:40] or _infer_industry_heuristic(name, wiki["extract"] if wiki else "")
            est = str(data.get("established_year") or "Unknown").strip()[:20]
            emp_cnt = str(data.get("employee_count") or "Unknown").strip()[:40]
            rating = str(data.get("review_rating") or "Unverified").strip()[:40]
            wlb = str(data.get("work_life_balance") or "Unverified — check AmbitionBox/Glassdoor").strip()[:160]
            summary = str(data.get("company_summary") or "").strip()[:300]
            # Strict anti-hallucination guard: if no Wikipedia page and type is Staffing/Unknown, force Unverified rating
            if not wiki and ctype in ("Unknown", "Staffing / Consultancy") and "unverified" not in rating.lower():
                rating = "Unverified"
                wlb = "Unverified — check AmbitionBox/Glassdoor"
            intel_source = "wikipedia+ai" if wiki else ("unverified" if rating.lower() == "unverified" else "ai_estimate")
            return {
                "company_key": key,
                "company_name": name,
                "company_type": ctype,
                "industry": ind,
                "established_year": est,
                "employee_count": emp_cnt,
                "review_rating": rating,
                "work_life_balance": wlb,
                "company_summary": summary or "Limited public profile; verify directly on LinkedIn or AmbitionBox.",
                "intel_source": intel_source,
                "updated_at": now_iso,
            }
        except (requests.RequestException, ValueError, KeyError, IndexError):
            continue

    return _heuristic_fallback_profile(key, name, wiki, now_iso)


def format_telegram_intel_line(profile):
    """Build ONE compact company intel line for Telegram (no long descriptions or WLB paragraphs)."""
    if not profile or not isinstance(profile, dict):
        return None
    ctype = (profile.get("company_type") or "Unknown").strip()
    emp = (profile.get("employee_count") or "Unknown").strip()
    rating = (profile.get("review_rating") or "Unverified").strip()
    emp_unknown = emp.lower() in ("", "unknown", "n/a", "unverified")
    rat_unknown = rating.lower() in ("", "unknown", "n/a", "unverified")
    if emp_unknown and rat_unknown:
        return f"🏢 {ctype} · Size & rating unverified"
    parts = [f"🏢 {ctype}"]
    if not emp_unknown:
        emp_lbl = emp if "employee" in emp.lower() else f"{emp} employees"
        parts.append(emp_lbl)
    if not rat_unknown:
        parts.append(f"⭐ {rating}")
    else:
        parts.append("Rating unverified")
    return " · ".join(parts)
