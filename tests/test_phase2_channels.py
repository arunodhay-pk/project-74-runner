"""Phase 2 tests: 8-ATS collectors, Channels A/B/C, 5-tier scoring, transactional SQL merge,
daily coverage metrics, sync_employers, SHA-pinned workflow, and Prep Studio upgrades.
"""
from datetime import datetime, timezone
import json
import os
import re

import openpyxl

from connectors import SUPPORTED_ATS_PLATFORMS, get_collector
from connectors import feed_fallback as ch_c
from scripts import db_manager as dbm
from scripts import discover_ats as da
from scripts import normalize_and_gate as ng
from scripts import run_pilot as rp
from scripts import sync_employers as se
from scripts import telegram_notifier as tn

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RULES = json.load(open(os.path.join(ROOT, "config", "filter_rules.json"), encoding="utf-8"))
NOW = datetime(2026, 12, 12, 10, 0, tzinfo=timezone.utc)


class _Resp:
    def __init__(self, status_code=200, json_data=None, text=""):
        self.status_code = status_code
        self._json = json_data
        self.text = text

    def json(self):
        return self._json


class _FakeSession:
    def __init__(self, get_resp=None, post_resp=None):
        self._get = get_resp
        self._post = post_resp

    def get(self, url, **kwargs):
        return self._get

    def post(self, url, **kwargs):
        return self._post

    def request(self, method, url, **kwargs):
        return self._get if method.upper() == "GET" else self._post


# ------------------------------------------------------------------ 1. Experience Range & 5-Tier Scoring
def test_experience_range_wording_vs_5_5_ceiling():
    assert ng.extract_min_experience_years("Business Analyst", "2-4 years of experience") == 2.0
    assert ng.extract_min_experience_years("Business Analyst", "3+ years experience") == 3.0
    assert ng.extract_min_experience_years("Business Analyst", "5 years of experience in BA") == 5.0
    assert ng.extract_min_experience_years("Business Analyst", "5-6 years of experience") == 5.0
    assert ng.extract_min_experience_years("Senior BA", "6-8 years of experience") == 6.0
    assert ng.extract_min_experience_years("Lead BA", "Minimum 7.5 year(s) of experience") == 7.5

    emp = {"company_slug": "acme", "name": "Acme", "verified_careers_url": "https://acme.com/careers",
           "host_allowlist": ["acme.com"], "date_field_type": "posted_date"}
    ok_raw = {"requisition_id": "R1", "title": "Business Analyst", "apply_url": "https://acme.com/j/1",
              "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11",
              "description": "Requires 5-6 years of experience in process analysis.", "status": "open"}
    rec_ok = ng.classify(ng.normalize_job(ok_raw, emp, RULES, NOW), RULES, NOW, max_min_experience_years=5.5)
    assert rec_ok["classification"] == ng.CLS_ALERT

    hi_raw = dict(ok_raw, requisition_id="R2", description="Requires 6-8 years of experience in process analysis.")
    rec_hi = ng.classify(ng.normalize_job(hi_raw, emp, RULES, NOW), RULES, NOW, max_min_experience_years=5.5)
    assert rec_hi["classification"] == ng.CLS_EXCL_SENIORITY


def test_five_score_tiers_and_manual_review_routing(tmp_path):
    assert ng.classify_score_tier(90) == ("priority_85_plus", "shortlisted", True)
    assert ng.classify_score_tier(80) == ("standard_77_84", "shortlisted", True)
    assert ng.classify_score_tier(75) == ("borderline_75_76", "shortlisted", True)
    assert ng.classify_score_tier(70) == ("manual_review_65_74", "manual_review", False)
    assert ng.classify_score_tier(55) == ("excluded_below_65", "below_threshold", False)

    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    dbm.init_db(db_path)

    emp = {"company_slug": "acme", "name": "Acme", "platform": "greenhouse",
           "verified_careers_url": "https://boards.greenhouse.io/acme",
           "host_allowlist": ["boards.greenhouse.io"], "date_field_type": "posted_date"}
    raw_jobs = [
        {"requisition_id": "S88", "title": "Business Analyst", "apply_url": "https://boards.greenhouse.io/acme/jobs/1",
         "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11", "description": "BA", "status": "open"},
        {"requisition_id": "S75", "title": "Business Analyst", "apply_url": "https://boards.greenhouse.io/acme/jobs/2",
         "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11", "description": "BA", "status": "open"},
        {"requisition_id": "S70", "title": "Business Analyst", "apply_url": "https://boards.greenhouse.io/acme/jobs/3",
         "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11", "description": "BA", "status": "open"},
        {"requisition_id": "S55", "title": "Business Analyst", "apply_url": "https://boards.greenhouse.io/acme/jobs/4",
         "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11", "description": "BA", "status": "open"},
    ]
    scores = {"S88": 88, "S75": 75, "S70": 70, "S55": 55}
    sent_msgs = []
    state, _, summary = rp.run(
        [emp], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        collectors={"greenhouse": lambda e, **kw: {"status": "OK", "jobs": raw_jobs, "errors": []}},
        verify=lambda u, h: (ng.LINK_VERIFIED, "ok"),
        send=lambda txt: (sent_msgs.append(txt) or (True, "ok")),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        scorer=lambda rec, prof: {"status": "scored", "score": scores[rec["requisition_id"]],
                                  "matched_skills": ["SQL"], "skill_gaps": ["Power BI"], "rationale": "ok"},
        candidate_profile={"max_acceptable_min_experience_years": 5.5},
    )
    assert summary["shortlisted"] == 2
    assert summary["manual_review"] == 1
    assert summary["below_threshold"] == 1
    assert len(sent_msgs) == 2
    assert any("[HIGH PRIORITY]" in m for m in sent_msgs)
    assert any("[BORDERLINE]" in m for m in sent_msgs)
    assert state["jobs"]["acme::S70"]["alert_status"] == "manual_review"
    assert state["jobs"]["acme::S70"]["score_tier"] == "manual_review_65_74"
    assert state["jobs"]["acme::S55"]["alert_status"] == "below_threshold"


# ------------------------------------------------------------------ 2. 8-ATS Collectors & Detection
def test_all_8_ats_platforms_registered_and_collect():
    for plat in SUPPORTED_ATS_PLATFORMS:
        assert get_collector(plat) is not None, f"Missing collector for {plat}"

    # SmartRecruiters
    sr_sess = _FakeSession(get_resp=_Resp(200, {
        "totalFound": 1,
        "content": [{"id": "99", "refNumber": "SR-99", "name": "Business Analyst",
                     "location": {"city": "Bengaluru", "country": "in"}, "releasedDate": "2026-12-11"}]
    }))
    sr_out = get_collector("smartrecruiters").collect(
        {"company_slug": "bosch", "smartrecruiters_company": "BoschGroup"}, session=sr_sess
    )
    assert len(sr_out.jobs) == 1 and sr_out.jobs[0]["country"] == "India"

    # Phenom People
    ph_sess = _FakeSession(post_resp=_Resp(200, {
        "eagerLoadRefineSearch": {"data": {"jobs": [
            {"jobId": "P1", "reqId": "REQ-P1", "title": "Process Analyst", "city": "Hyderabad",
             "country": "India", "postedDate": "2026-12-11", "applyUrl": "https://careers.example.com/job/P1"}
        ]}}
    }))
    ph_out = get_collector("phenom").collect(
        {"company_slug": "ex", "verified_careers_url": "https://careers.example.com/global/en"}, session=ph_sess
    )
    assert len(ph_out.jobs) == 1 and ph_out.jobs[0]["requisition_id"] == "REQ-P1"

    # JSON-LD extraction for SuccessFactors / iCIMS / Custom HTML
    jsonld_html = """<html><head><script type="application/ld+json">
    {"@type":"JobPosting","title":"Business Analyst","datePosted":"2026-12-11",
     "identifier":{"value":"J-42"},"url":"/jobs/42",
     "jobLocation":{"address":{"addressLocality":"Bengaluru","addressCountry":"India"}}}
    </script></head></html>"""
    c_out = get_collector("custom_html").collect(
        {"company_slug": "cust", "verified_careers_url": "https://careers.cust.com/jobs"},
        session=_FakeSession(get_resp=_Resp(200, text=jsonld_html)),
    )
    assert len(c_out.jobs) == 1 and c_out.jobs[0]["requisition_id"] == "J-42"

    # Extended ATS detection in discover_ats
    cands = da.extract_ats_candidates_from_html(
        '<a href="https://jobs.smartrecruiters.com/BoschGroup">Jobs</a>'
        '<a href="https://careers-acme.icims.com/jobs/search">iCIMS</a>'
        '<a href="https://jobs.sapsf.com/acme">SF</a>'
        'window.phApp.ddo = {};',
        final_url="https://careers.acme.com/en",
    )
    plats = {p for p, _ in cands}
    assert {"smartrecruiters", "icims", "successfactors", "phenom"}.issubset(plats)


# ------------------------------------------------------------------ 3. Channels A & C Integration
def test_channel_a_and_c_flow_through_unified_pipeline(tmp_path):
    assert ch_c.employer_name_matches("IndiGo", "IndiGo Airlines India") is True
    assert ch_c.employer_name_matches("IndiGo", "Indigo Agriculture") is False
    assert ch_c.employer_name_matches("Tata Consultancy Services", "Tata Consultancy Services Ltd") is True

    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    dbm.init_db(db_path)
    dbm.upsert_employer(db_path, {
        "company_slug": "swiggy", "company_name": "Swiggy", "ats_platform": "unsupported",
        "careers_url": None, "is_active": 0, "stage_status": "unsupported_ats", "coverage_status": "UNCOVERED",
    })

    def fake_broad(title_filter=None):
        stub = {"company_slug": "outside_co", "name": "Outside Co", "platform": "broad_market",
                "verified_careers_url": "https://outside.io/jobs/1", "host_allowlist": ["outside.io"],
                "date_field_type": "posted_date"}
        raw = {"requisition_id": "BM-1", "title": "Business Analyst", "apply_url": "https://outside.io/jobs/1",
               "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11",
               "description": "BA role", "status": "open", "detail_verified": True}
        return [(stub, raw)], []

    def fake_fallback(emps, title_filter=None):
        stub = {"company_slug": "swiggy", "name": "Swiggy", "platform": "fallback",
                "verified_careers_url": "https://adzuna.in/j/2", "host_allowlist": ["adzuna.in"],
                "date_field_type": "posted_date"}
        raw = {"requisition_id": "FB-2", "title": "Operations Analyst", "apply_url": "https://adzuna.in/j/2",
               "location_text": "Bengaluru, India", "country": "India", "posted_date_raw": "2026-12-11",
               "description": "Ops analyst", "status": "open", "detail_verified": True}
        return {"swiggy": [(stub, raw)]}, {"swiggy"}, []

    state, _, summary = rp.run(
        [], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        verify=lambda u, h: (ng.LINK_VERIFIED, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        enable_broad_market=True, enable_fallback=True,
        broad_fetcher=fake_broad, fallback_fetcher=fake_fallback,
    )
    assert summary["channel_a_jobs"] == 1
    assert summary["channel_c_jobs"] == 1
    assert state["jobs"]["outside_co::BM-1"]["source_channel"] == "channel_a_broad"
    assert state["jobs"]["swiggy::FB-2"]["source_channel"] == "channel_c_fallback"

    with dbm._connect(db_path) as conn:
        cov = conn.execute("SELECT coverage_status FROM employers WHERE company_slug='swiggy'").fetchone()[0]
    assert cov == "FALLBACK_COVERED"


# ------------------------------------------------------------------ 4. Transactional Merge & Sync Employers
def test_transactional_sql_merge_preserves_prep_studio_applied_and_discarded(tmp_path):
    remote_db = str(tmp_path / "remote.db")
    remote_sql = str(tmp_path / "remote.sql")
    local_db = str(tmp_path / "local.db")
    merged_sql = str(tmp_path / "merged.sql")
    check_db = str(tmp_path / "check.db")

    dbm.init_db(remote_db)
    dbm.save_state_dict(remote_db, {"schema_version": "1.0", "jobs": {
        "acme::J1": {
            "canonical_key": "acme::J1", "company_slug": "acme", "requisition_id": "J1",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-12-11",
            "apply_url": "https://acme.com/1", "fingerprint": "fp1", "event_id": "ev1",
            "classification": "alert", "state": "alert_sent", "status": "applied",
            "applied_at": "2026-12-12T08:00:00Z", "alerted_fingerprints": ["fp1"],
            "ai_score": 82, "alert_status": "shortlisted",
            "first_seen": "2026-12-11T08:00:00Z", "fingerprint_first_seen": "2026-12-11T08:00:00Z",
            "last_seen": "2026-12-11T08:00:00Z",
        },
    }})
    dbm.export_db_to_sql(remote_db, remote_sql)

    # Local worker still has J1 as 'open' AND discovered a new job J2
    dbm.init_db(local_db)
    dbm.save_state_dict(local_db, {"schema_version": "1.0", "jobs": {
        "acme::J1": {
            "canonical_key": "acme::J1", "company_slug": "acme", "requisition_id": "J1",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-12-11",
            "apply_url": "https://acme.com/1", "fingerprint": "fp1", "event_id": "ev1",
            "classification": "alert", "state": "alert_sent", "status": "open",
            "applied_at": None, "alerted_fingerprints": ["fp1"],
            "ai_score": 82, "alert_status": "shortlisted",
            "first_seen": "2026-12-11T08:00:00Z", "fingerprint_first_seen": "2026-12-11T08:00:00Z",
            "last_seen": "2026-12-12T09:00:00Z",
        },
        "acme::J2": {
            "canonical_key": "acme::J2", "company_slug": "acme", "requisition_id": "J2",
            "title": "Data Analyst", "location": "Bengaluru", "posted_date": "2026-12-12",
            "apply_url": "https://acme.com/2", "fingerprint": "fp2", "event_id": "ev2",
            "classification": "alert", "state": "discovered", "status": "open",
            "applied_at": None, "alerted_fingerprints": [],
            "ai_score": 78, "alert_status": "shortlisted",
            "first_seen": "2026-12-12T09:00:00Z", "fingerprint_first_seen": "2026-12-12T09:00:00Z",
            "last_seen": "2026-12-12T09:00:00Z",
        },
    }})

    dbm.merge_sql_state(remote_sql, local_db, merged_sql)
    dbm.load_db_from_sql(merged_sql, check_db)
    st = dbm.load_state_dict(check_db)
    assert st["jobs"]["acme::J1"]["status"] == "applied"
    assert st["jobs"]["acme::J1"]["applied_at"] == "2026-12-12T08:00:00Z"
    assert "acme::J2" in st["jobs"]


def test_sync_employers_adds_new_excel_rows_without_overwriting_existing(tmp_path):
    sql_path = str(tmp_path / "project74.sql")
    db_path = str(tmp_path / "p74.db")
    dbm.init_db(db_path)
    dbm.upsert_employer(db_path, {
        "company_slug": "accenture", "company_name": "Accenture", "ats_platform": "workday",
        "careers_url": "https://accenture.wd103.myworkdayjobs.com/AccentureCareers",
        "is_active": 1, "stage_status": "active_pilot", "coverage_status": "COLLECTOR_WORKING_WITH_JOBS",
    })
    dbm.export_db_to_sql(db_path, sql_path)

    xlsx = str(tmp_path / "master.xlsx")
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Expanded Employer Master"
    ws.append(["Employer / India hiring brand", "Employer type", "Industry", "Entity type",
               "India locations (seed)", "Official career URL", "ATS"])
    ws.append(["Accenture", "IT", "IT", "MNC", "Bengaluru", "https://accenture.com/careers", "Workday"])
    ws.append(["NewCorp India", "Product", "SaaS", "MNC", "Bengaluru", "https://jobs.lever.co/newcorp", "Lever"])
    wb.save(xlsx)

    res = se.sync_from_excel(xlsx, sql_path, db_path)
    assert res["newly_added"] == 1
    assert res["added_slugs"] == ["newcorp_india"]
    assert res["already_present"] == 1
    with dbm._connect(db_path) as conn:
        acc = conn.execute("SELECT is_active, ats_platform FROM employers WHERE company_slug='accenture'").fetchone()
        nc = conn.execute("SELECT ats_platform, coverage_status FROM employers WHERE company_slug='newcorp_india'").fetchone()
    assert acc["is_active"] == 1 and acc["ats_platform"] == "workday"
    assert nc["ats_platform"] == "lever" and nc["coverage_status"] == "ATS_IDENTIFIED"


# ------------------------------------------------------------------ 5. Workflow Security & Studio Checks
def test_workflow_is_sha_pinned_and_github_token_is_read_only():
    wf = open(os.path.join(ROOT, ".github", "workflows", "pilot_discovery.yml"), encoding="utf-8").read()
    uses = re.findall(r"uses:\s*([^\s#]+)", wf)
    assert len(uses) >= 3
    for u in uses:
        assert re.search(r"@[0-9a-f]{40}$", u), f"Action not pinned to 40-char SHA: {u}"
    assert "contents: write" not in wf
    assert "STATE_REPO_TOKEN" in wf
    assert "pull_request" not in wf


def test_prep_studio_phase2_state_repo_manual_review_and_metrics():
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    assert "arunodhay-pk/project-74-state" in html
    assert "Manual Review (65–74)" in html
    assert "Daily Progress &amp; 320-Employer Coverage Metrics" in html
    assert "STATE_REPO_TOKEN" not in html
