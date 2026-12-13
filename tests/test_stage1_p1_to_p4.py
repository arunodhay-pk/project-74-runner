"""Stage 1 Tests for P1 (Two-Stage Adzuna India), P2 (3-Company ATS Canaries),
P3 (Non-Overlapping Coverage & 30-Day Recency), and P4 (JD Completeness Migration & Rollback).
"""
from datetime import datetime, timezone
import os
import sqlite3

from connectors import adzuna_india as adz
from scripts import db_manager as dbm
from scripts import validate_canaries as vc

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


class _FakeResp:
    def __init__(self, status_code=200, data=None, text=""):
        self.status_code = status_code
        self._data = data
        self.text = text

    def json(self):
        return self._data


class _FakeAdzSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, params=None, **kw):
        self.calls.append((url, params))
        if self._responses:
            return self._responses.pop(0)
        return _FakeResp(200, {"results": []})


# ------------------------------------------------------------------ P1: Adzuna Two-Stage
def test_p1_adzuna_accounting_budget_fingerprint_dedup_and_registry_match(monkeypatch):
    monkeypatch.setenv("ADZUNA_APP_ID", "test_id")
    monkeypatch.setenv("ADZUNA_APP_KEY", "test_key")

    registry = [
        {"company_slug": "tata_consultancy_services", "company_name": "Tata Consultancy Services", "careers_url": "https://tcs.com/careers"},
        {"company_slug": "accenture", "company_name": "Accenture", "careers_url": "https://accenture.com/careers"},
    ]
    # 1st query page 1 hits 503 then succeeds with 25 items (triggers pagination page 2); page 2 returns 2 items
    page1_items = [
        {"id": "1001", "title": "Business Analyst", "company": {"display_name": "TCS"},
         "location": {"display_name": "Bengaluru"}, "created": "2026-12-12T06:00:00Z",
         "redirect_url": "https://adzuna.in/j/1001", "direct_apply_url": "https://tcs.com/apply/1001",
         "description": "Short snippet..."},
        {"id": "1002", "title": "Business Analyst", "company": {"display_name": "StartupX"},
         "location": {"display_name": "Hyderabad"}, "created": "2026-12-12T06:00:00Z",
         "redirect_url": "https://adzuna.in/j/1002",
         "description": "Responsibilities: map processes. Qualifications: 3+ years SQL."},
    ] + [
        {"id": f"200{i}", "title": "Operations Analyst", "company": {"display_name": "Accenture India"},
         "location": {"display_name": "Bengaluru"}, "created": "2026-12-12T06:00:00Z",
         "redirect_url": f"https://adzuna.in/j/200{i}", "description": "Snippet..."}
        for i in range(23)
    ]
    page2_items = [
        # Duplicate source_job_id 1001 (must dedup) + distinct req_id 3001
        {"id": "1001", "title": "Business Analyst", "company": {"display_name": "TCS"},
         "location": {"display_name": "Bengaluru"}, "created": "2026-12-12T06:00:00Z",
         "redirect_url": "https://adzuna.in/j/1001", "description": "Short snippet..."},
        {"id": "3001", "requisition_id": "REQ-A", "title": "Process Analyst", "company": {"display_name": "StartupY"},
         "location": {"display_name": "Chennai"}, "created": "2026-12-12T06:00:00Z",
         "redirect_url": "https://adzuna.in/j/3001", "description": "Snippet..."},
    ]

    sess = _FakeAdzSession([
        _FakeResp(503, {}),
        _FakeResp(200, {"results": page1_items}),
        _FakeResp(200, {"results": page2_items}),
    ])
    res = adz.run_adzuna_two_stage(
        registry, session=sess, queries=[("Business Analyst", "Bengaluru")],
        max_requests_per_run=10, max_requests_per_day=30, max_pages_per_query=2,
        max_retries=2, sleep=lambda s: None,
    )
    acct = res["accounting"]
    assert acct["primary_requests"] == 1
    assert acct["retry_requests"] == 1
    assert acct["pagination_requests"] == 1
    assert acct["total_http_requests"] == 3
    assert res["funnel_stage1_2"]["raw_retrieved"] == 27
    assert res["funnel_stage1_2"]["unique_after_dedup"] == 26
    assert res["funnel_stage1_2"]["matched_registry_channel_c"] == 24
    assert res["funnel_stage1_2"]["outside_registry_channel_a"] == 2

    by_id = {raw["source_job_id"]: (stub, raw) for stub, raw in res["items"]}
    assert by_id["1001"][0]["company_slug"] == "tata_consultancy_services"
    assert by_id["1001"][1]["adzuna_url"] == "https://adzuna.in/j/1001"
    assert by_id["1001"][1]["direct_employer_url"] == "https://tcs.com/apply/1001"
    assert by_id["1001"][1]["jd_completeness"] == "snippet_only"
    assert by_id["1002"][1]["jd_completeness"] == "full"

    # Re-running with same previous_fingerprint still executes fetch and flags response_unchanged=True
    sess2 = _FakeAdzSession([_FakeResp(200, {"results": page1_items}), _FakeResp(200, {"results": page2_items})])
    res2 = adz.run_adzuna_two_stage(
        registry, session=sess2, queries=[("Business Analyst", "Bengaluru")],
        previous_fingerprint=res["response_fingerprint"], sleep=lambda s: None,
    )
    assert res2["accounting"]["total_http_requests"] == 2
    assert res2["response_unchanged"] is True


# ------------------------------------------------------------------ P2: 3-Company Canaries
def test_p2_canary_classification_strict_and_isolated():
    # Mock 1 working with jobs, 1 bot-gated, 1 HTTP 500 failed
    class _CanarySess:
        def __init__(self, code, text="", json_data=None):
            self.code, self.text, self.json_data = code, text, json_data

        def get(self, url, **kw):
            return _FakeResp(self.code, self.json_data, self.text)

        def post(self, url, **kw):
            return _FakeResp(self.code, self.json_data, self.text)

    r_ok = vc.validate_one_canary(
        vc.CANARY_PORTALS[1],
        session=_CanarySess(200, json_data={"eagerLoadRefineSearch": {"data": {"jobs": [{"jobId": "1", "title": "BA"}]}}}),
    )
    assert r_ok["status"] == "COLLECTOR_WORKING_WITH_JOBS" and r_ok["jobs_found"] == 1

    r_gate = vc.validate_one_canary(vc.CANARY_PORTALS[2], session=_CanarySess(403, text="Access Denied"))
    assert r_gate["status"] == "MANUAL_VERIFICATION_REQUIRED"

    r_fail = vc.validate_one_canary(vc.CANARY_PORTALS[0], session=_CanarySess(500, text="Error"))
    assert r_fail["status"] == "COLLECTOR_FAILED"


# ------------------------------------------------------------------ P3: Non-Overlapping Coverage
def test_p3_non_overlapping_direct_union_fallback_and_30d_recency(tmp_path):
    db_path = str(tmp_path / "cov.db")
    dbm.init_db(db_path)
    for slug, cov, lsa in (
        ("emp_direct_only", "COLLECTOR_WORKING_WITH_JOBS", "2026-12-12T00:00:00Z"),
        ("emp_both", "COLLECTOR_WORKING_WITH_JOBS", "2026-12-12T00:00:00Z"),
        ("emp_fb_only", "FALLBACK_COVERED", "2026-12-12T00:00:00Z"),
        ("emp_uncovered", "UNCOVERED", None),
    ):
        dbm.upsert_employer(db_path, {
            "company_slug": slug, "company_name": slug, "ats_platform": "workday",
            "is_active": 1 if "direct" in slug or "both" in slug else 0,
            "coverage_status": cov, "last_success_at": lsa,
        })
    dbm.save_state_dict(db_path, {"schema_version": "1.0", "jobs": {
        "emp_both::1": {
            "canonical_key": "emp_both::1", "company_slug": "emp_both", "requisition_id": "1",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-12-10",
            "apply_url": "https://a.com/1", "fingerprint": "f1", "event_id": "e1",
            "classification": "alert", "state": "discovered", "status": "open",
            "alerted_fingerprints": [], "first_seen": "2026-12-10T00:00:00Z",
            "fingerprint_first_seen": "2026-12-10T00:00:00Z", "last_seen": "2026-12-10T00:00:00Z",
            "source_channel": "channel_c_fallback",
        },
        "emp_direct_only::2": {
            "canonical_key": "emp_direct_only::2", "company_slug": "emp_direct_only", "requisition_id": "2",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-09-01",
            "apply_url": "https://b.com/2", "fingerprint": "f2", "event_id": "e2",
            "classification": "alert", "state": "discovered", "status": "open",
            "alerted_fingerprints": [], "first_seen": "2026-09-01T00:00:00Z",
            "fingerprint_first_seen": "2026-09-01T00:00:00Z", "last_seen": "2026-09-01T00:00:00Z",
            "source_channel": "channel_b_direct",
        },
    }})
    now = datetime(2026, 12, 13, 0, 0, tzinfo=timezone.utc)
    cov = dbm.compute_non_overlapping_coverage(db_path, now_utc=now)
    assert cov["total_registry"] == 4
    assert cov["direct_only"] == 1
    assert cov["fallback_only"] == 1
    assert cov["covered_by_both"] == 1
    assert cov["unique_covered"] == 3
    assert cov["uncovered"] == 1
    assert cov["direct_only"] + cov["fallback_only"] + cov["covered_by_both"] == cov["unique_covered"]
    assert cov["unique_covered"] + cov["uncovered"] == cov["total_registry"]
    assert cov["active_30d_vacancy_producing"] == 1  # only emp_both has job within 30 days


# ------------------------------------------------------------------ P4: JD Completeness Migration & Rollback
def test_p4_evidence_based_migration_idempotency_recalc_and_rollback(tmp_path):
    assert dbm.classify_jd_completeness(description="Responsibilities: X. Qualifications: Y.", detail_verified=True) == "full"
    assert dbm.classify_jd_completeness(source_channel="channel_c_fallback", description="Short summary...") == "snippet_only"
    assert dbm.classify_jd_completeness(description="", manual_supplied=True) == "manual_full"
    assert dbm.classify_jd_completeness(description=None) == "unknown"

    db_path = str(tmp_path / "p4.db")
    backup_sql = str(tmp_path / "backup.sql")
    dbm.init_db(db_path)
    dbm.save_state_dict(db_path, {"schema_version": "1.0", "jobs": {
        "acme::HIST": {
            "canonical_key": "acme::HIST", "company_slug": "acme", "requisition_id": "HIST",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-12-10",
            "apply_url": "https://acme.com/1", "fingerprint": "f1", "event_id": "e1",
            "classification": "alert", "state": "alert_sent", "status": "open",
            "alerted_fingerprints": ["f1"], "ai_score": 78.0, "alert_status": "shortlisted",
            "first_seen": "2026-12-10T00:00:00Z", "fingerprint_first_seen": "2026-12-10T00:00:00Z",
            "last_seen": "2026-12-10T00:00:00Z",
        },
        "acme::FULL": {
            "canonical_key": "acme::FULL", "company_slug": "acme", "requisition_id": "FULL",
            "title": "BA", "location": "Bengaluru", "posted_date": "2026-12-11",
            "apply_url": "https://acme.com/2", "fingerprint": "f2", "event_id": "e2",
            "classification": "alert", "state": "discovered", "status": "open",
            "alerted_fingerprints": [], "ai_score": 81.0, "alert_status": "shortlisted",
            "first_seen": "2026-12-11T00:00:00Z", "fingerprint_first_seen": "2026-12-11T00:00:00Z",
            "last_seen": "2026-12-11T00:00:00Z",
        },
    }})
    dbm.export_db_to_sql(db_path, backup_sql)

    evidence = {
        "acme::FULL": {"description": "Responsibilities: Process mapping. Qualifications: 3+ years BA.", "detail_verified": True}
    }
    res1 = dbm.migrate_p4_jd_completeness(
        db_path, jd_evidence_by_key=evidence,
        recalculate_fn=lambda row, desc: {"status": "scored", "score": 83.0},
    )
    assert res1["unknown"] == 1 and res1["full"] == 1 and res1["recalculated"] == 1

    st = dbm.load_state_dict(db_path)["jobs"]
    # Historical row preserved ai_score=78, NOT blindly copied into validated_score!
    assert st["acme::HIST"]["ai_score"] == 78.0
    assert st["acme::HIST"]["jd_completeness"] == "unknown"
    assert st["acme::HIST"]["validated_score"] is None
    # Verified full row recalculated validated_score=83.0
    assert st["acme::FULL"]["jd_completeness"] == "full"
    assert st["acme::FULL"]["validated_score"] == 83.0

    # Idempotent second run changes nothing
    res2 = dbm.migrate_p4_jd_completeness(db_path, jd_evidence_by_key=evidence)
    assert res2["recalculated"] == 0

    # Rollback without backup drops the 3 P4 columns cleanly
    rb = dbm.rollback_p4_jd_completeness(db_path)
    assert rb["mode"] == "rebuilt_without_p4_columns"
    conn = sqlite3.connect(db_path)
    cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    conn.close()
    assert "validated_score" not in cols and "ai_score" in cols

    # Prep Studio separates doc gen from application readiness
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    assert "function getJobReadiness(" in html
    assert "Application-ready" in html
    assert "Document generation blocked" in html
