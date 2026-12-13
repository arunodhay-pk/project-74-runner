"""P2 — 3-Company ATS Canary Validator (SAP SuccessFactors, Phenom People, iCIMS).

Validates ONLY 3 representative public portals (one per ATS platform, identifiable tenant/site,
no auth or bot-bypass) and classifies each strictly as:
  - COLLECTOR_WORKING_WITH_JOBS
  - COLLECTOR_WORKING_NO_JOBS
  - MANUAL_VERIFICATION_REQUIRED
  - COLLECTOR_FAILED

Never auto-marks any other employer on the same ATS platform as covered.
"""
from datetime import datetime, timezone
import json
import re
from urllib.parse import urlsplit

import requests

from connectors import get_collector

CANARY_PORTALS = (
    {
        "company_slug": "axtria",
        "company_name": "Axtria",
        "ats_platform": "successfactors",
        "tenant_or_site": "axtriaindiP",
        "careers_url": "https://career10.successfactors.com/sfcareer/jobreqcareer?company=axtriaindiP",
    },
    {
        "company_slug": "abb",
        "company_name": "ABB",
        "ats_platform": "phenom",
        "tenant_or_site": "careers.abb/global/en",
        "careers_url": "https://careers.abb/global/en",
    },
    {
        "company_slug": "persistent_systems",
        "company_name": "Persistent Systems",
        "ats_platform": "icims",
        "tenant_or_site": "careers-persistentsystems.icims.com",
        "careers_url": "https://careers-persistentsystems.icims.com/jobs/search?ss=1",
    },
)

_BOT_OR_AUTH_HINTS = (
    "captcha", "verify you are human", "cloudflare", "access denied",
    "loginflowrequired", "please sign in", "bot protection",
)


def validate_one_canary(portal, session=None):
    """Run live (or mocked) validation on ONE canary portal without touching any other employer."""
    sess = session or requests.Session()
    plat = portal["ats_platform"]
    url = portal["careers_url"]
    collector = get_collector(plat)
    now_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

    if collector is None:
        return {
            **portal,
            "checked_at": now_iso,
            "status": "COLLECTOR_FAILED",
            "jobs_found": 0,
            "detail": f"No collector registered for {plat}",
        }

    emp_cfg = {
        "company_slug": portal["company_slug"],
        "name": portal["company_name"],
        "platform": plat,
        "verified_careers_url": url,
        "endpoint": url,
        "host_allowlist": [(urlsplit(url).hostname or "").lower()],
    }
    outcome = collector.collect(emp_cfg, session=sess)
    err_blob = " ".join(outcome.errors).lower()

    if outcome.jobs:
        status = "COLLECTOR_WORKING_WITH_JOBS"
        detail = f"Verified {len(outcome.jobs)} live posting(s)"
    elif any(tok in err_blob for tok in ("http 401", "http 403", "http 429", "captcha", "access denied")):
        status = "MANUAL_VERIFICATION_REQUIRED"
        detail = f"Portal restricted/bot-gated: {'; '.join(outcome.errors[:2])}"
    elif outcome.incomplete or outcome.errors:
        status = "COLLECTOR_FAILED"
        detail = "; ".join(outcome.errors[:2]) or "Collector incomplete"
    else:
        # Check if the HTML itself was a JS-rendered shell or auth/bot gate vs genuine 0 jobs
        try:
            r = sess.get(url, headers={"User-Agent": "Mozilla/5.0 Project74-Canary/1.0"}, timeout=12)
            low_body = (r.text or "").lower()
            if r.status_code in (401, 403, 429) or any(h in low_body for h in _BOT_OR_AUTH_HINTS):
                status = "MANUAL_VERIFICATION_REQUIRED"
                detail = f"HTTP {r.status_code} or auth/bot wall detected"
            elif r.status_code == 200:
                status = "COLLECTOR_WORKING_NO_JOBS"
                detail = "HTTP 200 reachable; 0 postings extracted by static parser"
            else:
                status = "COLLECTOR_FAILED"
                detail = f"HTTP {r.status_code}"
        except requests.RequestException as exc:
            status = "COLLECTOR_FAILED"
            detail = f"Probe error: {type(exc).__name__}"

    return {
        **portal,
        "checked_at": now_iso,
        "status": status,
        "jobs_found": len(outcome.jobs),
        "sample_titles": [j.get("title") for j in outcome.jobs[:3]],
        "detail": detail,
    }


def validate_all_canaries(portals=CANARY_PORTALS, session=None):
    """Validate only the 3 designated ATS canary portals."""
    return [validate_one_canary(p, session=session) for p in portals]
