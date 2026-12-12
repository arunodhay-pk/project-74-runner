import json
import os
import sqlite3
from datetime import datetime, timezone

import pytest

from scripts import db_manager as dbm
from scripts import discover_ats as da
from scripts import prepare_applications as pa


# ------------------------------------------------------------------ 1. Workday URL parsing
@pytest.mark.parametrize("raw,exp_host,exp_tenant,exp_site,exp_url", [
    (
        "https://fractal.wd1.myworkdayjobs.com/Careers",
        "fractal.wd1.myworkdayjobs.com", "fractal", "Careers",
        "https://fractal.wd1.myworkdayjobs.com/Careers",
    ),
    (
        "https://acme.wd5.myworkdayjobs.com/en-US/External_Careers/job/Bengaluru/BA_123",
        "acme.wd5.myworkdayjobs.com", "acme", "External_Careers",
        "https://acme.wd5.myworkdayjobs.com/External_Careers",
    ),
    (
        "https://accenture.wd103.myworkdayjobs.com/wday/cxs/accenture/AccentureCareers/jobs",
        "accenture.wd103.myworkdayjobs.com", "accenture", "AccentureCareers",
        "https://accenture.wd103.myworkdayjobs.com/AccentureCareers",
    ),
])
def test_parse_workday_url_canonical_and_never_wday_site(raw, exp_host, exp_tenant, exp_site, exp_url):
    got = da.parse_workday_url(raw)
    assert got == {"host": exp_host, "tenant": exp_tenant, "site": exp_site, "careers_url": exp_url}
    assert got["site"].lower() != "wday"


def test_parse_workday_url_rejects_non_workday_or_bare_wday():
    assert da.parse_workday_url("https://careers.example.com/jobs") is None
    assert da.parse_workday_url("https://acme.wd1.myworkdayjobs.com/wday/invalid") is None


# ------------------------------------------------------------------ 2. HTML ATS extraction & brand guard
def test_extract_ats_candidates_from_html():
    html = """
    <a href="https://acme.wd1.myworkdayjobs.com/wday/cxs/acme/Careers/jobs">WD</a>
    <a href="https://boards.greenhouse.io/stripe">GH</a>
    <a href="https://jobs.lever.co/razorpay">LV</a>
    <a href="https://jpmc.fa.oraclecloud.com/hcmUI/CandidateExperience/en/sites/CX_1001/requisitions">ORC</a>
    """
    cands = da.extract_ats_candidates_from_html(html)
    kinds = {k for k, _ in cands}
    assert kinds == {"workday", "greenhouse", "lever", "oracle_cloud"}
    wd = [info for k, info in cands if k == "workday"][0]
    assert wd["careers_url"] == "https://acme.wd1.myworkdayjobs.com/Careers"


def test_brand_matches_blocks_false_positive_board_collision():
    assert da.brand_matches("TCS", "Thornbury Community Services") is False
    assert da.brand_matches("Stripe", "Stripe Inc") is True
    assert da.brand_matches("Adobe", "Adobe Systems") is True


def test_promote_batch_prioritizes_fast_apis_and_respects_cap(tmp_path):
    db_path = str(tmp_path / "p74.db")
    dbm.init_db(db_path)
    for i in range(10):
        dbm.upsert_employer(db_path, {
            "company_slug": f"wd_{i:02d}", "company_name": f"WD {i}", "ats_platform": "workday",
            "connector_config_json": {"platform": "workday"}, "is_active": 0, "stage_status": "staged_for_scoring",
        })
    for i in range(10):
        dbm.upsert_employer(db_path, {
            "company_slug": f"gh_{i:02d}", "company_name": f"GH {i}", "ats_platform": "greenhouse",
            "connector_config_json": {"platform": "greenhouse"}, "is_active": 0, "stage_status": "staged_for_scoring",
        })
    promoted = da.promote_batch(db_path, batch_size=15)
    assert len(promoted) == 15
    assert promoted[:10] == [f"gh_{i:02d}" for i in range(10)]
    assert len(dbm.load_active_employers(db_path)) == 15


# ------------------------------------------------------------------ 3. Local prep briefs & status CLI
def test_prepare_applications_generates_truthful_brief_and_marks_status(tmp_path):
    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    out_dir = str(tmp_path / "shortlisted_prep")
    resume_txt = str(tmp_path / "resume.txt")

    with open(resume_txt, "w", encoding="utf-8") as f:
        f.write(
            "- Delivered Oracle Fusion and OSVC requirements gathering, BRDs, and UAT across enterprise rollouts.\n"
            "- Built automated SQL and Power Query reporting dashboards reducing manual effort by 40%.\n"
        )

    dbm.init_db(db_path)
    dbm.save_state_dict(db_path, {
        "schema_version": "1.0",
        "jobs": {
            "genpact::JR10035930": {
                "canonical_key": "genpact::JR10035930", "company_slug": "genpact", "requisition_id": "JR10035930",
                "title": "Business Analyst - Enterprise Programs 4B", "location": "Bangalore",
                "posted_date": "2026-12-11", "apply_url": "https://genpact.wd108.myworkdayjobs.com/job/1",
                "fingerprint": "fp1", "event_id": "6ac1940266b13e48", "classification": "alert",
                "state": "alert_sent", "status": "open", "alerted_fingerprints": ["fp1"],
                "ai_score": 75.0, "alert_status": "shortlisted",
                "matched_skills_json": json.dumps(["Requirements Gathering", "SQL", "Automated Reporting"]),
                "skill_gaps_json": json.dumps(["CBAP Certification", "Power BI"]),
                "first_seen": "2026-12-11T13:25:59Z", "fingerprint_first_seen": "2026-12-11T13:25:59Z",
                "last_seen": "2026-12-11T14:04:48Z", "terminal_at": None, "notification_payload": None,
                "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
            }
        },
    })
    dbm.export_db_to_sql(db_path, sql_path)

    profile = {
        "experience_years": 3.5,
        "domain_experience": ["Oracle Fusion", "OSVC", "Order-to-Cash"],
        "core_skills": ["BRDs", "UAT", "SQL", "Power Query"],
    }
    created = pa.generate_prep_briefs(db_path, out_dir, profile, resume_txt)
    assert len(created) == 1
    assert created[0].endswith(os.path.join("genpact_JR10035930", "prep_brief.md"))
    content = open(created[0], encoding="utf-8").read()
    assert "75/100" in content
    assert "Oracle Fusion and OSVC requirements gathering" in content
    assert "CBAP Certification" in content and "Do NOT claim unheld tools" in content

    # Mark applied and verify persisted in SQL dump
    now = datetime(2026, 12, 11, 15, 0, tzinfo=timezone.utc)
    assert pa.mark_job_status(sql_path, db_path, md_path, "genpact::JR10035930", "applied", now=now) is True
    db2 = str(tmp_path / "verify.db")
    dbm.load_db_from_sql(sql_path, db2)
    j = dbm.load_state_dict(db2)["jobs"]["genpact::JR10035930"]
    assert j["status"] == "applied" and j["applied_at"] == "2026-12-11T15:00:00Z"

    # Mark closed
    assert pa.mark_job_status(sql_path, db_path, md_path, "genpact::JR10035930", "closed", now=now) is True
    dbm.load_db_from_sql(sql_path, db2)
    j2 = dbm.load_state_dict(db2)["jobs"]["genpact::JR10035930"]
    assert j2["status"] == "closed"


# ------------------------------------------------------------------ 4. Mobile Studio & Telegram link
def test_telegram_75_plus_includes_open_prep_studio_link():
    from scripts import telegram_notifier as tn
    payload = {
        "event_id": "6ac1940266b13e48",
        "canonical_key": "genpact::JR10035930",
        "company_name": "Genpact",
        "title": "Business Analyst",
        "requisition_id": "JR10035930",
        "location": "Bangalore",
        "apply_url": "https://genpact.wd108.myworkdayjobs.com/External_Careers/job/1",
        "verified_careers_url": "https://genpact.wd108.myworkdayjobs.com/External_Careers",
        "link_status": "LINK_VERIFIED",
        "classification": "alert",
        "reasons": [],
        "source_posted_date": "2026-12-11",
        "ai_score": 82.0,
        "matched_skills": ["Oracle Fusion", "SQL", "BRDs"],
        "skill_gaps": ["Power BI"],
    }
    msg = tn.format_message(payload, "2026-12-11T13:25:59Z")
    lines = msg.splitlines()
    apply_idx = next(i for i, l in enumerate(lines) if l.startswith("Apply:"))
    assert 'href="https://arunodhay-pk.github.io/project-74-studio/?key=genpact%3A%3AJR10035930"' in lines[apply_idx + 1]
    assert ">Open Prep Studio</a>" in lines[apply_idx + 1]


def test_mobile_studio_html_has_required_features_and_zero_pii():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    html = open(os.path.join(root, "mobile_studio", "index.html"), encoding="utf-8").read()
    assert "jspdf" in html and "docx" in html
    assert "gemini-3.8-flash" in html and "gemini-3.5-flash-lite" in html and '"LOW"' in html
    assert "Export Setup JSON" in html and "Import Setup JSON" in html
    assert "Download Resume (.pdf)" in html and "Download Cover Letter (.docx)" in html
    assert "Download Autofill Packet (.json)" in html and "Mark as Applied" in html
    import re
    assert not re.search(r"[a-z0-9._%+-]+@gmail\.com", html, re.I)
    assert not re.search(r"\b\d{8,10}:[A-Za-z0-9_-]{25,}\b", html)


# ------------------------------------------------------------------ 5. Expansion Milestone Tests
def test_brand_collision_blocks_air_india_and_indigo_ag():
    assert da.brand_matches("Air India", "Air — Creative Ops") is False
    assert da.brand_matches("IndiGo", "Indigo Agriculture Carbon Farming") is False
    assert "air" not in da.candidate_slugs("Air India")
    assert "indigo" not in da.candidate_slugs("IndiGo")


def test_discover_career_url_enrichment_with_mock_session():
    class FakeR:
        def __init__(self, code, url, text):
            self.status_code, self.url, self.text = code, url, text

    class FakeSess:
        def get(self, url, **kw):
            if "careers.razorpay.com" in url:
                return FakeR(200, "https://careers.razorpay.com/", "<title>Careers at Razorpay</title>")
            return FakeR(404, url, "")

    found_url, html = da.discover_career_url("Razorpay", session=FakeSess())
    assert found_url == "https://careers.razorpay.com/"
    assert "Razorpay" in html


def test_promote_batch_respects_existing_active_and_queues_extras(tmp_path):
    db_path = str(tmp_path / "batch.db")
    dbm.init_db(db_path)
    # 13 already active
    for i in range(13):
        dbm.upsert_employer(db_path, {
            "company_slug": f"act_{i:02d}", "company_name": f"Act {i}", "ats_platform": "workday",
            "connector_config_json": {"platform": "workday"}, "is_active": 1, "stage_status": "active_stage_b",
        })
    # 5 newly verified staged
    for i in range(5):
        dbm.upsert_employer(db_path, {
            "company_slug": f"new_{i:02d}", "company_name": f"New {i}", "ats_platform": "greenhouse",
            "connector_config_json": {"platform": "greenhouse"}, "is_active": 0, "stage_status": "staged_for_scoring",
        })
    promoted = da.promote_batch(db_path, batch_size=15)
    assert len(promoted) == 2
    assert len(dbm.load_active_employers(db_path)) == 15
    with sqlite3.connect(db_path) as conn:
        queued = conn.execute("SELECT COUNT(*) FROM employers WHERE stage_status = 'verified_queued'").fetchone()[0]
    assert queued == 3


def test_discarded_status_and_scan_funnel_counters_in_markdown(tmp_path):
    db_path = str(tmp_path / "funnel.db")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    dbm.init_db(db_path)
    dbm.upsert_employer(db_path, {
        "company_slug": "genpact", "company_name": "Genpact", "ats_platform": "workday",
        "connector_config_json": {"platform": "workday"}, "is_active": 1, "stage_status": "active_pilot",
    })
    dbm.save_state_dict(db_path, {
        "schema_version": "1.0",
        "jobs": {
            "genpact::R1": {
                "canonical_key": "genpact::R1", "company_slug": "genpact", "requisition_id": "R1",
                "title": "Business Analyst", "location": "Bengaluru", "posted_date": "2026-12-11",
                "apply_url": "https://genpact.wd108.myworkdayjobs.com/job/1",
                "fingerprint": "f1", "event_id": "1111111111111111", "classification": "alert",
                "state": "alert_sent", "status": "open", "alerted_fingerprints": ["f1"],
                "ai_score": 82.0, "alert_status": "shortlisted",
                "first_seen": "2026-12-11T10:00:00Z", "fingerprint_first_seen": "2026-12-11T10:00:00Z",
                "last_seen": "2026-12-11T10:00:00Z", "terminal_at": None, "notification_payload": None,
                "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
            },
            "genpact::R2": {
                "canonical_key": "genpact::R2", "company_slug": "genpact", "requisition_id": "R2",
                "title": "Senior BA", "location": "Bengaluru", "posted_date": "2026-12-11",
                "apply_url": "https://genpact.wd108.myworkdayjobs.com/job/2",
                "fingerprint": "f2", "event_id": "2222222222222222", "classification": "excluded_seniority",
                "state": "discovered", "status": "open", "alerted_fingerprints": [],
                "ai_score": None, "alert_status": "discovered",
                "first_seen": "2026-12-11T10:00:00Z", "fingerprint_first_seen": "2026-12-11T10:00:00Z",
                "last_seen": "2026-12-11T10:00:00Z", "terminal_at": "2026-12-11T10:00:00Z",
                "notification_payload": None, "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
            },
            "genpact::R3": {
                "canonical_key": "genpact::R3", "company_slug": "genpact", "requisition_id": "R3",
                "title": "BI Analyst", "location": "Bengaluru", "posted_date": "2026-12-11",
                "apply_url": "https://genpact.wd108.myworkdayjobs.com/job/3",
                "fingerprint": "f3", "event_id": "3333333333333333", "classification": "alert",
                "state": "discovered", "status": "open", "alerted_fingerprints": [],
                "ai_score": 61.0, "alert_status": "below_threshold",
                "first_seen": "2026-12-11T10:00:00Z", "fingerprint_first_seen": "2026-12-11T10:00:00Z",
                "last_seen": "2026-12-11T10:00:00Z", "terminal_at": None, "notification_payload": None,
                "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
            },
        },
    })
    dbm.record_scan_health(db_path, "run-99", {"employers": {"genpact": {"status": "OK", "jobs_seen": 3, "errors": []}}}, "2026-12-12T06:00:00Z")
    assert dbm.update_job_status(db_path, "genpact::R1", "discarded", applied_at="2026-12-12T06:15:00Z") is True
    j1 = dbm.load_state_dict(db_path)["jobs"]["genpact::R1"]
    assert j1["status"] == "discarded" and j1["terminal_at"] == "2026-12-12T06:15:00Z" and j1["applied_at"] is None

    dbm.export_shortlist_markdown(db_path, md_path, batch="A")
    md = open(md_path, encoding="utf-8").read()
    assert "**Latest Scan Summary:** Batch: A (1/1 Verified Employers) | Total Roles Inspected: 3 | Filtered (>5.5 Yrs / Location): 1 | Scored <75: 1 | Shortlisted 75+: 1" in md
    assert "`discarded`" in md


def test_scan_batch_migration_and_batch_partitioning(tmp_path):
    # 1. Legacy SQL dump WITHOUT scan_batch column -> must auto-migrate to default 'A'
    legacy_sql = str(tmp_path / "legacy.sql")
    with open(legacy_sql, "w", encoding="utf-8") as f:
        f.write(
            "CREATE TABLE IF NOT EXISTS employers ("
            "company_slug TEXT PRIMARY KEY, company_name TEXT NOT NULL, ats_platform TEXT NOT NULL, "
            "careers_url TEXT, connector_config_json TEXT, is_active INTEGER NOT NULL DEFAULT 0, "
            "stage_status TEXT NOT NULL DEFAULT 'staged_for_scoring', last_scanned_at TEXT, notes TEXT);\n"
            "INSERT INTO employers (company_slug, company_name, ats_platform, connector_config_json, is_active, stage_status) "
            "VALUES ('accenture', 'Accenture', 'workday', '{\"platform\":\"workday\"}', 1, 'active_pilot');\n"
            "INSERT INTO employers (company_slug, company_name, ats_platform, connector_config_json, is_active, stage_status) "
            "VALUES ('bayer', 'Bayer', 'workday', '{\"platform\":\"workday\"}', 0, 'verified_queued');\n"
        )
    db_path = str(tmp_path / "migrated.db")
    dbm.load_db_from_sql(legacy_sql, db_path)

    promoted_b = da.promote_queued_to_batch_b(db_path)
    assert promoted_b == ["bayer"]
    assert [e["company_slug"] for e in dbm.get_active_employers(db_path, "A")] == ["accenture"]
    assert [e["company_slug"] for e in dbm.get_active_employers(db_path, "B")] == ["bayer"]
    assert [e["company_slug"] for e in dbm.get_active_employers(db_path, "all")] == ["accenture", "bayer"]
    assert [e["company_slug"] for e in dbm.get_active_employers(db_path, None)] == ["accenture", "bayer"]

    md_b = str(tmp_path / "shortlist_b.md")
    dbm.export_shortlist_markdown(db_path, md_b, batch="B")
    assert "Batch: B (1/2 Verified Employers)" in open(md_b, encoding="utf-8").read()


def test_mobile_studio_dashboard_features_and_zero_pii():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    html = open(os.path.join(root, "mobile_studio", "index.html"), encoding="utf-8").read()
    assert "Dashboard Overview" in html and "Prep Workspace" in html
    assert "Cumulative Skill Gaps" in html and "Discard" in html
    assert "Highest Score" in html and "relativeAgeLabel" in html and "Asia/Kolkata" in html
    import re
    assert not re.search(r"\+91[\s-]?\d{10}", html)
    assert not re.search(r"[a-z0-9._%+-]+@gmail\.com", html, re.I)
