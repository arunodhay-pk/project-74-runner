import json
import os
import sqlite3
from datetime import datetime, timezone

import openpyxl
import pytest

from scripts import db_manager as dbm
from scripts import import_employers as imp
from scripts import normalize_and_gate as ng
from scripts import run_pilot

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 11, 10, 0, tzinfo=timezone.utc)


def load(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return json.load(f)


RULES = load("config/filter_rules.json")
FX = load("tests/fixtures/edge_case_jobs.json")


def test_sqlite_sql_round_trip_is_deterministic(tmp_path):
    db1 = str(tmp_path / "a.db")
    sql1 = str(tmp_path / "a.sql")
    db2 = str(tmp_path / "b.db")
    sql2 = str(tmp_path / "b.sql")

    dbm.init_db(db1)
    dbm.upsert_employer(db1, {
        "company_slug": "zebra", "company_name": "Zebra", "ats_platform": "greenhouse",
        "careers_url": "https://boards.greenhouse.io/zebra", "is_active": 0, "stage_status": "staged_for_scoring",
    })
    dbm.upsert_employer(db1, {
        "company_slug": "alpha", "company_name": "Alpha's Co", "ats_platform": "workday",
        "careers_url": "https://alpha.wd1.myworkdayjobs.com/Careers",
        "connector_config_json": {"platform": "workday", "host_allowlist": ["alpha.wd1.myworkdayjobs.com"]},
        "is_active": 1, "stage_status": "active_pilot",
    })
    dbm.save_state_dict(db1, {
        "schema_version": "1.0",
        "jobs": {
            "alpha::R-1": {
                "canonical_key": "alpha::R-1", "fingerprint": "fp1", "event_id": "0123456789abcdef",
                "classification": "alert", "state": "alert_sent", "status": "open",
                "first_seen": "2026-12-08T15:00:00Z", "fingerprint_first_seen": "2026-12-08T15:00:00Z",
                "last_seen": "2026-12-11T10:00:00Z", "terminal_at": None, "notification_payload": None,
                "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
                "alerted_fingerprints": ["fp0", "fp1"], "ai_score": 84.5,
            }
        },
    }, metadata_by_key={"alpha::R-1": {"title": "Business Analyst", "location": "Bengaluru", "posted_date": "2026-12-10", "apply_url": "https://alpha.wd1.myworkdayjobs.com/job/1"}})
    dbm.record_scan_health(db1, "run-1", {"employers": {"alpha": {"status": "OK", "jobs_seen": 5, "errors": []}}}, "2026-12-11T10:00:00Z")

    dbm.export_db_to_sql(db1, sql1)
    dbm.load_db_from_sql(sql1, db2)
    dbm.export_db_to_sql(db2, sql2)

    assert open(sql1, encoding="utf-8").read() == open(sql2, encoding="utf-8").read()
    restored = dbm.load_state_dict(db2)
    j = restored["jobs"]["alpha::R-1"]
    assert j["alerted_fingerprints"] == ["fp0", "fp1"]
    assert j["ai_score"] == 84.5 and j["title"] == "Business Analyst"
    active = dbm.load_active_employers(db2)
    assert [e["company_slug"] for e in active] == ["alpha"]


def test_migrate_json_state_preserves_alerted_fingerprints_and_terminals(tmp_path):
    db_path = str(tmp_path / "m.db")
    seen = {
        "schema_version": "1.0",
        "jobs": {
            "accenture::R1": {
                "canonical_key": "accenture::R1", "fingerprint": "f1", "event_id": "1111111111111111",
                "classification": "alert", "state": "alert_sent", "status": "open",
                "first_seen": "2026-12-08T15:03:43Z", "fingerprint_first_seen": "2026-12-08T15:03:43Z",
                "last_seen": "2026-12-10T10:00:00Z", "terminal_at": None, "notification_payload": None,
                "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
                "alerted_fingerprints": ["f0", "f1"],
            },
            "fractal::SR-46929": {
                "canonical_key": "fractal::SR-46929", "fingerprint": "f2", "event_id": "2222222222222222",
                "classification": "excluded_non_india", "state": "discovered", "status": "open",
                "first_seen": "2026-12-08T15:03:43Z", "fingerprint_first_seen": "2026-12-09T13:46:57Z",
                "last_seen": "2026-12-09T13:46:57Z", "terminal_at": "2026-12-09T13:46:57Z",
                "notification_payload": None, "failed_attempts": 0, "dlq_retry_count": 0,
                "next_retry_at": None, "alerted_fingerprints": ["f_old"],
            },
        },
    }
    health = {"last_run": "2026-12-11T08:00:00Z", "employers": {"accenture": {"status": "OK", "jobs_seen": 1, "errors": []}}}
    dbm.migrate_json_state(db_path, seen, health, run_id="test_mig")

    got = dbm.load_state_dict(db_path)["jobs"]
    assert got["accenture::R1"]["alerted_fingerprints"] == ["f0", "f1"]
    assert got["fractal::SR-46929"]["terminal_at"] == "2026-12-09T13:46:57Z"
    assert got["fractal::SR-46929"]["alerted_fingerprints"] == ["f_old"]
    with sqlite3.connect(db_path) as conn:
        assert conn.execute("SELECT COUNT(*) FROM scan_health").fetchone()[0] == 1


@pytest.mark.parametrize("url,ats,ev,expected", [
    ("https://acme.wd1.myworkdayjobs.com/Careers", "", "", "workday"),
    ("https://boards.greenhouse.io/stripe", "", "", "greenhouse"),
    ("https://jobs.lever.co/razorpay", "", "", "lever"),
    ("https://jpmc.fa.oraclecloud.com/hcmUI/CandidateExperience", "", "", "oracle_cloud"),
    ("https://careers.example.com/", "Greenhouse", "", "greenhouse"),
    ("https://careers.example.com/", "Unknown", "", "unsupported"),
])
def test_classify_ats(url, ats, ev, expected):
    assert imp.classify_ats(url, ats, ev) == expected


def test_import_workbook_sets_pilot_staged_and_unsupported(tmp_path):
    xlsx = str(tmp_path / "employers.xlsx")
    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Expanded Employer Master"
    ws.append(["Employer / India hiring brand", "Employer type", "Industry", "Entity type", "India locations (seed)",
               "Official career URL", "ATS", "ATS evidence", "India hiring evidence / source", "Discovery source",
               "Verification status", "Last checked", "Notes"])
    ws.append(["Accenture", "IT", "Tech", "MNC", "India", "https://www.accenture.com/in-en/careers", "Unknown", "", "", "", "Seed", "", ""])
    ws.append(["Stripe", "Fintech", "Payments", "MNC", "Bengaluru", "https://boards.greenhouse.io/stripe", "Unknown", "", "", "", "Seed", "", ""])
    ws.append(["Mystery Corp", "Other", "Retail", "Local", "India", "https://mystery.example.com/jobs", "Unknown", "", "", "", "Seed", "", ""])
    wb.save(xlsx)

    db_path = str(tmp_path / "p74.db")
    counts = imp.import_workbook(xlsx, db_path, os.path.join(ROOT, "config", "pilot_employers.json"))
    assert counts["active_pilot"] == 4  # 4 pilots from pilot_employers.json
    assert counts["staged_for_scoring"] == 1
    assert counts["unsupported_ats"] == 1

    with sqlite3.connect(db_path) as conn:
        rows = {r[0]: (r[1], r[2], r[3]) for r in conn.execute("SELECT company_slug, ats_platform, is_active, stage_status FROM employers")}
    assert rows["accenture"] == ("workday", 1, "active_pilot")
    assert rows["stripe"] == ("greenhouse", 0, "staged_for_scoring")
    assert rows["mystery_corp"] == ("unsupported", 0, "unsupported_ats")


def test_run_pilot_sqlite_end_to_end_and_shortlist(tmp_path):
    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    dbm.init_db(db_path)
    sent = []
    coll = lambda emp, **kw: {"jobs": [dict(FX["jobs"]["fresh_india"])], "errors": [], "status": "OK"}
    _, _, summary = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "seen.json"), str(tmp_path / "health.json"), NOW,
        collectors={"workday": coll}, verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path, run_id="r-100",
    )
    assert summary["sent"] == 1 and os.path.exists(sql_path) and os.path.exists(md_path)
    md = open(md_path, encoding="utf-8").read()
    assert "Business Analyst" in md and "Chennai" in md

    # Reload into a brand-new DB from SQL dump and verify second run is a duplicate
    db2 = str(tmp_path / "p74_reloaded.db")
    dbm.load_db_from_sql(sql_path, db2)
    _, _, s2 = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "seen.json"), str(tmp_path / "health.json"), NOW,
        collectors={"workday": coll}, verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db2, sql_path=sql_path, md_path=md_path, run_id="r-101",
    )
    assert len(sent) == 1 and s2["sent"] == 0 and s2["duplicate"] == 1
