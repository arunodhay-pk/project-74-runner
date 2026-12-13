"""Unit tests for Experience Typo Guard, Salary/Exp Extraction, Industry Intel,
Usage Telemetry, State-Repo Candidate Profile Sync, and Prep Studio UI Upgrades.
"""
from datetime import datetime, timezone
import json
import os
import re

from connectors import company_intel as ci
from connectors import serpapi_google_jobs as serp
from scripts import db_manager as dbm
from scripts import normalize_and_gate as ng
from scripts import run_pilot as rp
from scripts import scorer as sc

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RULES = json.load(open(os.path.join(ROOT, "config", "filter_rules.json"), encoding="utf-8"))
NOW = datetime(2026, 12, 13, 9, 0, tzinfo=timezone.utc)


def _make_rec(title, desc, salary_raw=None):
    emp = {"company_slug": "acme", "name": "Acme", "verified_careers_url": "https://acme.com/careers",
           "host_allowlist": ["acme.com"], "date_field_type": "posted_date"}
    raw = {"requisition_id": "T1", "title": title, "apply_url": "https://acme.com/jobs/1",
           "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-12",
           "description": desc, "salary_text": salary_raw, "status": "open"}
    return ng.classify(ng.normalize_job(raw, emp, RULES, NOW), RULES, NOW, max_min_experience_years=5.5)


def test_experience_typo_guard_passes_ba_typos_and_rejects_execs_and_genuine_senior():
    # Missing-hyphen typos on BA role -> pass with flag & note
    r25 = _make_rec("Business Analyst", "Requires 25+ years of experience in SQL and BRDs.")
    assert r25["classification"] == ng.CLS_ALERT
    assert r25["experience_typo_suspect"] == 1
    assert "25 yrs" in r25["experience_typo_note"] and "2–5" in r25["experience_typo_note"]

    r15 = _make_rec("Business Analyst", "Minimum 15 years of experience in reporting.")
    assert r15["classification"] == ng.CLS_ALERT
    assert r15["experience_typo_suspect"] == 1
    assert "1–5" in r15["experience_typo_note"]

    # Executive title with 15 yrs -> MUST STILL REJECT!
    r_dir = _make_rec("Director - Business Analyst", "Minimum 15 years of experience in enterprise ops.")
    assert r_dir["classification"] == ng.CLS_EXCL_SENIORITY
    assert r_dir["experience_typo_suspect"] == 0

    r_vp = _make_rec("VP Business Analyst", "Requires 15+ years of experience.")
    assert r_vp["classification"] == ng.CLS_EXCL_SENIORITY

    # Genuine senior 10+ yrs on BA -> still rejects
    r10 = _make_rec("Business Analyst", "Requires 10+ years of experience in consulting.")
    assert r10["classification"] == ng.CLS_EXCL_SENIORITY


def test_salary_and_experience_extraction_never_invents_undisclosed():
    r_with = _make_rec("Business Analyst", "Requires 2-5 years of experience. CTC: ₹12-16 LPA.")
    assert r_with["experience_text"] == "2-5 years"
    assert r_with["salary_text"] and "12-16 LPA" in r_with["salary_text"]

    r_none = _make_rec("Business Analyst", "Requires 3+ years of experience in Agile delivery.")
    assert r_none["experience_text"] == "3+ years"
    assert r_none["salary_text"] is None

    parsed = sc._extract_json_obj(json.dumps({
        "score": 80, "matched_skills": ["SQL"], "skill_gaps": [], "rationale": "Strong match.",
        "role_one_liner": "Owns BRDs and reporting.", "salary_text": "₹10-14 LPA", "experience_text": "2–5 years",
    }))
    assert parsed["salary_text"] == "₹10-14 LPA" and parsed["experience_text"] == "2–5 years"

    parsed_null = sc._extract_json_obj(json.dumps({
        "score": 78, "matched_skills": ["SQL"], "skill_gaps": [], "rationale": "Match.",
        "salary_text": None, "experience_text": "3+ years",
    }))
    assert parsed_null["salary_text"] is None


def test_company_intel_industry_and_serpapi_account_api():
    assert ci._infer_industry_heuristic("HCLTech", "Indian multinational technology company") == "IT Services"
    assert ci._infer_industry_heuristic("Right Move Staffing Solutions") == "Staffing"
    assert ci._infer_industry_heuristic("JPMorganChase", "global financial services bank") == "Banking"

    class _AcctSess:
        def get(self, url, params=None, **kw):
            return type("R", (), {"status_code": 200, "json": lambda self: {"this_month_usage": 14, "searches_per_month": 250}})()

    acct = serp.fetch_serpapi_account_usage(api_key="dummy_key", session=_AcctSess())
    assert acct == {"month_used": 14, "month_limit": 250}


def test_usage_logs_persistence_and_merge_sql_state(tmp_path):
    rem_db = str(tmp_path / "rem.db")
    rem_sql = str(tmp_path / "rem.sql")
    loc_db = str(tmp_path / "loc.db")
    out_sql = str(tmp_path / "out.sql")
    chk_db = str(tmp_path / "chk.db")

    dbm.init_db(rem_db)
    dbm.record_usage_log(rem_db, {
        "recorded_at": "2026-12-13T04:17:00Z", "workflow_name": "pilot-discovery",
        "github_minutes": 1.4, "serpapi_calls_run": 7, "serpapi_month_used": 7,
        "serpapi_month_limit": 250, "gemini_calls_run": 35, "jobs_scored": 35,
    })
    dbm.export_db_to_sql(rem_db, rem_sql)

    dbm.init_db(loc_db)
    dbm.record_usage_log(loc_db, {
        "recorded_at": "2026-12-13T04:17:00Z", "workflow_name": "pilot-discovery",
        "github_minutes": 1.4, "serpapi_calls_run": 7, "serpapi_month_used": 7,
        "serpapi_month_limit": 250, "gemini_calls_run": 35, "jobs_scored": 35,
    })
    dbm.record_usage_log(loc_db, {
        "recorded_at": "2026-12-13T08:17:00Z", "workflow_name": "pilot-discovery",
        "github_minutes": 1.2, "serpapi_calls_run": 0, "serpapi_month_used": 7,
        "serpapi_month_limit": 250, "gemini_calls_run": 2, "jobs_scored": 2,
    })
    dbm.merge_sql_state(rem_sql, loc_db, out_sql)
    dbm.load_db_from_sql(out_sql, chk_db)
    with dbm._connect(chk_db) as conn:
        rows = conn.execute("SELECT * FROM usage_logs ORDER BY recorded_at ASC").fetchall()
    assert len(rows) == 2  # deduplicated first row + appended second row
    assert rows[1]["github_minutes"] == 1.2


def test_load_runtime_candidate_profile_prefers_state_dir_and_strips_pii(tmp_path):
    state_dir = str(tmp_path / "state")
    os.makedirs(state_dir)
    with open(os.path.join(state_dir, "candidate_profile.json"), "w", encoding="utf-8") as f:
        json.dump({
            "designation": "Business Analyst",
            "skills": ["SQL", "Oracle Fusion", "BRD"],
            "email": "should_be_stripped@example.com",
            "phone": "555-0100",
        }, f)
    prof = rp.load_runtime_candidate_profile(state_dir=state_dir)
    assert prof["designation"] == "Business Analyst"
    assert "SQL" in prof["skills"]
    assert "email" not in prof and "phone" not in prof


def test_prep_studio_theme_cards_my_profile_and_usage_dashboard_zero_extra_scripts():
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    # Zero new external <script> tags added (only the 2 existing jsPDF & docx.js pinned CDNs)
    scripts = re.findall(r'<script[^>]+src=["\']([^"\']+)["\']', html, re.I)
    assert len(scripts) == 2
    for token in (
        '[data-theme="light"]', "btnThemeToggle", "fCompType", "tabProfile", "tabUsage",
        "Save &amp; Sync Profile", "usageChartSvg", "Public Repo · Unlimited ($0)",
        "Check Exp Typo", "formatCompanyUpper", "renderJobMetaBadges", "usage_logs",
    ):
        assert token in html, f"Missing Prep Studio feature: {token}"
