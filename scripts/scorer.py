"""Truthful Gemini AI match scorer (Stage B Milestone 2).

Calls the Gemini REST API (`generateContent`) with polite pacing (<= 8 RPM) and
graceful `pending_score` fallback when `GEMINI_API_KEY` is absent or rate-limited.
"""
import json
import logging
import os
import re
import time

import requests

log = logging.getLogger("project74.scorer")

DEFAULT_MODEL = "gemini-3.5-flash-lite"
MODEL_CASCADE = (
    "gemini-3.5-flash-lite",
    "gemini-4-hydrogen",
    "gemini-3.1-flash-lite",
    "gemini-3.8-flash",
)
FALLBACK_MODEL = MODEL_CASCADE[1]
SHORTLIST_THRESHOLD = 75.0
MIN_INTERVAL_SECONDS = 7.5  # <= 8 requests / minute
DEFAULT_TIMEOUT = 15
API_BASE = "https://generativelanguage.googleapis.com/v1beta/models"


def load_candidate_profile(profile_path=None):
    """Load candidate profile from CANDIDATE_PROFILE_JSON env var or git-ignored local JSON."""
    raw = os.environ.get("CANDIDATE_PROFILE_JSON", "").strip()
    if raw:
        try:
            data = json.loads(raw)
            if isinstance(data, dict):
                return data
        except ValueError:
            log.warning("CANDIDATE_PROFILE_JSON is not valid JSON")
            return None
    if profile_path and os.path.exists(profile_path):
        try:
            with open(profile_path, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, dict):
                return data
        except (OSError, ValueError):
            log.warning("Failed to load local candidate profile")
    return None


def get_max_experience_years(profile, default=5.5):
    if isinstance(profile, dict) and profile.get("max_acceptable_min_experience_years") is not None:
        try:
            return float(profile["max_acceptable_min_experience_years"])
        except (TypeError, ValueError):
            pass
    return float(default)


def build_prompt(job, profile):
    """Build strict truthful rubric prompt for Gemini JSON scoring."""
    profile_summary = json.dumps(profile, sort_keys=True, ensure_ascii=False)
    desc = (job.get("description") or "")[:6000]
    loc = (job.get("structured_location") or {}).get("text") or job.get("location") or ""
    return (
        "You are a strict, truthful technical recruiter evaluating a job description against a candidate profile.\n"
        "RULES:\n"
        "1. NEVER assume, infer, or hallucinate skills or tools not explicitly stated in the candidate profile.\n"
        "2. Explicitly penalize the score and list every missing required/preferred tool (for example Power BI, "
        "Tableau, Python, Salesforce, SAP, etc. if requested in the JD and absent from the profile) in `skill_gaps`.\n"
        "3. Score strictly from 0 to 100 using ONLY this weighted rubric:\n"
        "   - Enterprise / ERP / CRM / Order-to-Cash / Service domain fit (35%): Oracle Fusion, OSVC, CPQ, AR, "
        "FOM/OSM, enterprise delivery.\n"
        "   - Business Analysis & Agile execution (40%): BRDs, FRDs, user stories, UAT, stakeholder management, "
        "requirements gathering, Scrum/Agile.\n"
        "   - Data & reporting tools (25%): SQL/MySQL, Power Query, Excel macros, QlikView, automated reporting.\n"
        "4. Return STRICT JSON ONLY with keys: "
        '{"score": <number 0-100>, "matched_skills": [<strings>], "skill_gaps": [<strings>], '
        '"rationale": "<1-2 sentences>", '
        '"role_one_liner": "<1 concise sentence <=160 chars summarizing what this role does from the JD>", '
        '"salary_text": "<exact salary/CTC string if disclosed in JD, else null>", '
        '"experience_text": "<concise required experience string from JD e.g. 2-5 years, else null>"}.\n\n'
        f"CANDIDATE PROFILE:\n{profile_summary}\n\n"
        f"JOB TITLE: {job.get('title', '')}\n"
        f"COMPANY: {job.get('company_name') or job.get('company_slug', '')}\n"
        f"LOCATION: {loc}\n"
        f"JOB DESCRIPTION:\n{desc}\n"
    )


def _extract_json_obj(text):
    s = (text or "").strip()
    if s.startswith("```"):
        s = re.sub(r"^```(?:json)?\s*|\s*```$", "", s, flags=re.I | re.S).strip()
    data = json.loads(s)
    if not isinstance(data, dict) or "score" not in data:
        raise ValueError("missing score key")
    score = max(0.0, min(100.0, float(data["score"])))
    matched = [str(x).strip() for x in (data.get("matched_skills") or []) if str(x).strip()][:10]
    gaps = [str(x).strip() for x in (data.get("skill_gaps") or []) if str(x).strip()][:10]
    rationale = str(data.get("rationale") or "").strip()[:400]
    one_liner = re.sub(r"\s+", " ", str(data.get("role_one_liner") or "")).strip()[:160]
    sal_raw = data.get("salary_text")
    sal_txt = re.sub(r"\s+", " ", str(sal_raw)).strip()[:80] if sal_raw and str(sal_raw).strip().lower() not in ("null", "none", "not mentioned", "n/a") else None
    exp_raw = data.get("experience_text")
    exp_txt = re.sub(r"\s+", " ", str(exp_raw)).strip()[:60] if exp_raw and str(exp_raw).strip().lower() not in ("null", "none", "n/a") else None
    return {"status": "scored", "score": round(score, 1), "matched_skills": matched,
            "skill_gaps": gaps, "rationale": rationale, "role_one_liner": one_liner or None,
            "salary_text": sal_txt, "experience_text": exp_txt}


class GeminiScorer:
    """Rate-paced Gemini REST scorer with graceful `pending_score` fallback."""

    def __init__(self, api_key=None, model=None, fallback_model=None, models=None, session=None, sleep=time.sleep,
                 clock=time.monotonic, min_interval=MIN_INTERVAL_SECONDS):
        self.api_key = (api_key if api_key is not None else os.environ.get("GEMINI_API_KEY", "")).strip()
        primary = (model or os.environ.get("GEMINI_MODEL") or DEFAULT_MODEL).strip()
        if models is not None:
            chain = [m.strip() for m in models if m and m.strip()]
        else:
            chain = [primary]
            if fallback_model:
                chain.append(fallback_model.strip())
            chain.extend(MODEL_CASCADE)
        # Deduplicate while preserving order
        self.models = list(dict.fromkeys(chain))
        self.model = self.models[0]
        self.session = session or requests
        self.sleep = sleep
        self.clock = clock
        self.min_interval = float(min_interval)
        self._last_call = None

    def _pace(self):
        now = self.clock()
        if self._last_call is not None:
            wait = self.min_interval - (now - self._last_call)
            if wait > 0:
                self.sleep(wait)
        self._last_call = self.clock()

    def _call_model(self, model_name, body, headers):
        url = f"{API_BASE}/{model_name}:generateContent"
        try:
            resp = self.session.post(url, headers=headers, json=body, timeout=DEFAULT_TIMEOUT)
        except (requests.Timeout, requests.ConnectionError) as exc:
            log.warning("Gemini (%s) request failed: %s", model_name, type(exc).__name__)
            return None, type(exc).__name__
        return resp, None

    def score_job(self, job, profile):
        if not self.api_key or not profile:
            return {"status": "pending_score", "reason": "missing_config"}
        self._pace()
        body = {
            "contents": [{"parts": [{"text": build_prompt(job, profile)}]}],
            "generationConfig": {
                "responseMimeType": "application/json",
                "thinkingConfig": {"thinkingLevel": "LOW"},
            },
        }
        headers = {"Content-Type": "application/json", "x-goog-api-key": self.api_key}

        last_reason = "unknown"
        for model_name in self.models:
            resp, err = self._call_model(model_name, body, headers)
            if err is not None:
                last_reason = err
                continue
            if resp.status_code in (404, 429, 503):
                last_reason = f"http {resp.status_code}"
                log.warning("Gemini (%s) HTTP %s; failing over to next model", model_name, resp.status_code)
                continue
            if resp.status_code != 200:
                log.warning("Gemini (%s) HTTP %s; marking pending_score", model_name, resp.status_code)
                return {"status": "pending_score", "reason": f"http {resp.status_code}"}
            try:
                payload = resp.json()
                text = payload["candidates"][0]["content"]["parts"][0]["text"]
                return _extract_json_obj(text)
            except (ValueError, KeyError, IndexError, TypeError) as exc:
                log.warning("Gemini (%s) malformed response: %s", model_name, type(exc).__name__)
                return {"status": "pending_score", "reason": "malformed_response"}

        log.warning("All Gemini cascade models failed (%s); marking pending_score", last_reason)
        return {"status": "pending_score", "reason": last_reason}


def score_job(job, profile, api_key=None, model=None, session=None, sleep=time.sleep, clock=time.monotonic):
    """Module-level convenience wrapper around GeminiScorer."""
    return GeminiScorer(api_key=api_key, model=model, session=session, sleep=sleep, clock=clock).score_job(job, profile)
