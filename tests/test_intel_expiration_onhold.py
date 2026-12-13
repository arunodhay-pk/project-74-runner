"""Unit tests for Company Intel, role_one_liner, Safe Auto-Expiration, and On Hold / Apply Later."""
from datetime import datetime, timezone
import json
import os
import sqlite3

import requests

from connectors import company_intel as ci
from scripts import db_manager as dbm
from scripts import expiration_engine as exp
from scripts import scorer as sc
from scripts import telegram_notifier as tn

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 13, 8, 0, tzinfo=timezone.utc)


def _job(key, slug="acme", status="open", channel="channel_b_direct", score=80.0,
         last_seen="2026-12-13T06:00:00Z", is_expired=0, missed_scans=0):
    return {
        "canonical_key": key, "company_slug": slug, "requisition_id": key.split("::")[-1],
        "title": "Business Analyst", "location": "Bengaluru, India", "posted_date": "2026-12-12",
        "apply_url": f"https://{slug}.example.com/jobs/{key.split('::')[-1]}",
        "fingerprint": f"fp-{key}", "event_id": "1234567890abcdef",
        "classification": "alert", "state": "alert_sent", "status": status,
        "alerted_fingerprints": [f"fp-{key}"], "ai_score": score, "alert_status": "shortlisted",
        "first_seen": last_seen, "fingerprint_first_seen": last_seen, "last_seen": last_seen,
        "source_channel": channel, "is_expired": is_expired, "missed_scans": missed_scans,
    }


def test_company_profiles_and_expiration_migration_and_rollback(tmp_path):
    db_path = str(tmp_path / "m.db")
    dbm.init_db(db_path)
    dbm.upsert_company_profile(db_path, {
        "company_key": "hcltech", "company_name": "HCLTech", "company_type": "MNC",
        "established_year": "1976", "employee_count": "~220,000", "review_rating": "~3.7/5 (est.)",
        "work_life_balance": "Generally moderate across IT delivery.", "company_summary": "Global IT services MNC.",
        "intel_source": "wikipedia+ai", "updated_at": "2026-12-13T08:00:00Z",
    })
    assert dbm.is_company_profile_fresh(db_path, "hcltech", max_age_days=90, now_utc=NOW) is True

    # Round-trip SQL export/load preserves company_profiles & expiration fields
    sql_path = str(tmp_path / "p74.sql")
    dbm.save_state_dict(db_path, {"schema_version": "1.0", "jobs": {
        "hcltech::R1": {**_job("hcltech::R1", slug="hcltech"), "role_one_liner": "Leads Agile BA delivery."}
    }})
    dbm.export_db_to_sql(db_path, sql_path)
    db2 = str(tmp_path / "m2.db")
    dbm.load_db_from_sql(sql_path, db2)
    assert dbm.get_company_profile(db2, "hcltech")["company_type"] == "MNC"
    assert dbm.load_state_dict(db2)["jobs"]["hcltech::R1"]["role_one_liner"] == "Leads Agile BA delivery."

    # Reversible rollback removes company_profiles and the 5 new jobs columns cleanly
    rb = dbm.rollback_intel_and_expiration(db2)
    assert rb["mode"] == "rolled_back_intel_and_expiration"
    conn = sqlite3.connect(db2)
    tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table'").fetchall()}
    jcols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    conn.close()
    assert "company_profiles" not in tables
    assert "is_expired" not in jcols and "role_one_liner" not in jcols and "ai_score" in jcols


def test_merge_sql_state_protects_on_hold_from_runner_open(tmp_path):
    rem_db = str(tmp_path / "rem.db")
    rem_sql = str(tmp_path / "rem.sql")
    loc_db = str(tmp_path / "loc.db")
    out_sql = str(tmp_path / "out.sql")
    chk_db = str(tmp_path / "chk.db")

    dbm.init_db(rem_db)
    dbm.save_state_dict(rem_db, {"schema_version": "1.0", "jobs": {
        "acme::H1": _job("acme::H1", status="on_hold"),
    }})
    dbm.export_db_to_sql(rem_db, rem_sql)

    dbm.init_db(loc_db)
    dbm.save_state_dict(loc_db, {"schema_version": "1.0", "jobs": {
        "acme::H1": {**_job("acme::H1", status="open"), "role_one_liner": "Updated summary."},
    }})
    dbm.merge_sql_state(rem_sql, loc_db, out_sql)
    dbm.load_db_from_sql(out_sql, chk_db)
    j = dbm.load_state_dict(chk_db)["jobs"]["acme::H1"]
    assert j["status"] == "on_hold"  # user on_hold NEVER overwritten by runner open
    assert j["role_one_liner"] == "Updated summary."


def test_direct_ats_2_missed_scans_expiration_non_expiry_on_failure_and_reopen():
    jobs = {"acme::J1": _job("acme::J1"), "acme::J2": _job("acme::J2")}
    # Collector failure -> must NOT increment missed_scans
    exp.apply_direct_ats_expiration(jobs, {"acme": {"status": "SCAN_INCOMPLETE", "jobs_seen": 0}}, {}, NOW)
    assert jobs["acme::J1"]["missed_scans"] == 0 and jobs["acme::J1"]["is_expired"] == 0

    # 0 raw postings -> must NOT increment missed_scans
    exp.apply_direct_ats_expiration(jobs, {"acme": {"status": "OK", "jobs_seen": 0}}, {}, NOW)
    assert jobs["acme::J1"]["missed_scans"] == 0

    # Scan 1 OK with J2 seen, J1 missing -> missed_scans = 1 (not expired yet)
    exp.apply_direct_ats_expiration(jobs, {"acme": {"status": "OK", "jobs_seen": 1}}, {"acme": {"acme::J2"}}, NOW)
    assert jobs["acme::J1"]["missed_scans"] == 1 and jobs["acme::J1"]["is_expired"] == 0

    # Scan 2 OK with J2 seen, J1 missing again -> missed_scans = 2 -> EXPIRED!
    res = exp.apply_direct_ats_expiration(jobs, {"acme": {"status": "OK", "jobs_seen": 1}}, {"acme": {"acme::J2"}}, NOW)
    assert res["expired"] == ["acme::J1"]
    assert jobs["acme::J1"]["is_expired"] == 1 and jobs["acme::J1"]["expired_reason"] == "missing_2_ats_scans"

    # Scan 3: J1 reappears live -> automatically clears expiration!
    res3 = exp.apply_direct_ats_expiration(jobs, {"acme": {"status": "OK", "jobs_seen": 2}}, {"acme": {"acme::J1", "acme::J2"}}, NOW)
    assert res3["reopened"] == ["acme::J1"]
    assert jobs["acme::J1"]["is_expired"] == 0 and jobs["acme::J1"]["missed_scans"] == 0 and jobs["acme::J1"]["expired_reason"] is None


def test_url_liveness_404_410_closed_text_vs_403_429_timeout_and_ttl():
    class _R:
        def __init__(self, code, text=""):
            self.status_code, self.text = code, text

    class _S:
        def __init__(self, outcome):
            self.outcome = outcome

        def get(self, url, **kw):
            if isinstance(self.outcome, Exception):
                raise self.outcome
            return self.outcome

    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(404))) == (True, "http_404_410")
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(410))) == (True, "http_404_410")
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(200, "Sorry, this job is no longer available."))) == (True, "closed_page_text")
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(403, "Forbidden"))) == (False, None)
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(429, "Too Many Requests"))) == (False, None)
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(_R(503, "Unavailable"))) == (False, None)
    assert exp.check_single_url_liveness("https://x.com/j", session=_S(requests.Timeout("timed out"))) == (False, None)

    # Broad-market TTL: 15d open expires; 15d on_hold does NOT expire; 22d on_hold flags expired
    jobs = {
        "a::1": _job("a::1", slug="a", status="open", channel="channel_a_broad", last_seen="2026-11-27T08:00:00Z"),
        "a::2": _job("a::2", slug="a", status="on_hold", channel="channel_a_broad", last_seen="2026-11-27T08:00:00Z"),
        "a::3": _job("a::3", slug="a", status="on_hold", channel="channel_a_broad", last_seen="2026-11-20T08:00:00Z"),
    }
    exp.apply_broad_market_ttl(jobs, NOW)
    assert jobs["a::1"]["is_expired"] == 1 and jobs["a::1"]["expired_reason"] == "stale_14d"
    assert jobs["a::2"]["is_expired"] == 0  # on_hold NOT hidden at 14d
    assert jobs["a::3"]["is_expired"] == 1 and jobs["a::3"]["expired_reason"] == "stale_21d_on_hold"


def test_role_one_liner_unverified_company_intel_and_compact_telegram():
    parsed = sc._extract_json_obj(json.dumps({
        "score": 82, "matched_skills": ["BRD"], "skill_gaps": [], "rationale": "Good fit.",
        "role_one_liner": "Maps As-Is/To-Be workflows and automates Oracle operational reporting.",
    }))
    assert parsed["role_one_liner"] == "Maps As-Is/To-Be workflows and automates Oracle operational reporting."

    # Obscure staffing agency with no Wikipedia page -> strictly Unverified
    class _NoWiki:
        def get(self, url, **kw):
            return type("R", (), {"status_code": 404, "json": lambda self: {}})()

    obscure = ci.enrich_company_profile("right_move_staffing", "Right Move Staffing Solutions Private Limited", api_key="", session=_NoWiki(), now_utc=NOW)
    assert obscure["company_type"] == "Staffing / Consultancy"
    assert obscure["review_rating"] == "Unverified"
    assert "AmbitionBox" in obscure["work_life_balance"]
    assert ci.format_telegram_intel_line(obscure) == "🏢 Staffing / Consultancy · Size & rating unverified"

    mnc_line = ci.format_telegram_intel_line({
        "company_type": "MNC", "employee_count": "~220,000", "review_rating": "~3.7/5 (est.)"
    })
    assert mnc_line == "🏢 MNC · ~220,000 employees · ⭐ ~3.7/5 (est.)"

    msg = tn.format_message({
        "event_id": "1234567890abcdef", "canonical_key": "hcltech::GJ-1", "company_name": "HCLTech",
        "title": "Business Analyst", "location": "Chennai, India", "apply_url": "https://hcltech.com/j/1",
        "link_status": "LINK_VERIFIED", "classification": "alert", "ai_score": 80,
        "matched_skills": ["BRD"], "skill_gaps": [], "company_intel_line": mnc_line,
    }, first_seen="2026-12-13T08:00:00Z")
    assert "🏢 MNC · ~220,000 employees · ⭐ ~3.7/5 (est.)" in msg


def test_prep_studio_has_on_hold_expired_and_company_intel_modal():
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    for token in (
        "tabOnHold", "tabExpired", "Hold / Later", "Move to Active",
        "Company Intel", "intelModal", "AmbitionBox ↗", "Glassdoor ↗", "LinkedIn ↗",
        "Fetch Intel Now", "company_profiles", "project74_company_intel_cache_v1",
    ):
        assert token in html, f"Missing UI element in mobile_studio/index.html: {token}"
