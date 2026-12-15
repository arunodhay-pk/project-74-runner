"""Unit tests for SerpApi Google Jobs India collector (Channels A & C, budget guard, full-JD scoring)."""
from datetime import datetime, timezone
import json
import os

from connectors import serpapi_google_jobs as serp
from scripts import db_manager as dbm
from scripts import normalize_and_gate as ng
from scripts import run_pilot as rp
from scripts import telegram_notifier as tn

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
RULES = json.load(open(os.path.join(ROOT, "config", "filter_rules.json"), encoding="utf-8"))
NOW = datetime(2026, 12, 13, 4, 17, tzinfo=timezone.utc)


class _Resp:
    def __init__(self, status_code=200, data=None):
        self.status_code = status_code
        self._data = data or {}

    def json(self):
        return self._data


class _FakeSerpSession:
    def __init__(self, responses):
        self._responses = list(responses)
        self.calls = []

    def get(self, url, params=None, **kw):
        self.calls.append((url, params))
        return self._responses.pop(0) if self._responses else _Resp(200, {"jobs_results": []})


def test_serpapi_slot_guard_date_parser_and_api_key_redaction():
    assert serp.should_run_serpapi_slot(datetime(2026, 12, 13, 4, 17, tzinfo=timezone.utc)) is True
    assert serp.should_run_serpapi_slot(datetime(2026, 12, 13, 10, 17, tzinfo=timezone.utc)) is False
    assert serp.should_run_serpapi_slot(datetime(2026, 12, 13, 10, 17, tzinfo=timezone.utc), force=True) is True

    assert serp.parse_google_jobs_posted_at("14 hours ago", now_utc=NOW) == "2026-12-13"
    assert serp.parse_google_jobs_posted_at("2 days ago", now_utc=NOW) == "2026-12-11"
    assert serp.parse_google_jobs_posted_at("30+ days ago", now_utc=NOW) == "Posted 30+ Days Ago"

    redacted = tn.redact("GET https://serpapi.com/search.json?engine=google_jobs&api_key=SECRET123456&gl=in")
    assert "SECRET123456" not in redacted


def test_serpapi_two_stage_routing_budget_cap_and_full_jd_validated_score(tmp_path, monkeypatch):
    monkeypatch.setenv("SERPAPI_API_KEY", "dummy_serp_key_for_test")

    registry = [
        {"company_slug": "tata_consultancy_services", "company_name": "Tata Consultancy Services",
         "careers_url": "https://tcs.com/careers", "coverage_status": "UNCOVERED"},
        {"company_slug": "accenture", "company_name": "Accenture",
         "careers_url": "https://accenture.com/careers", "coverage_status": "COLLECTOR_WORKING_WITH_JOBS"},
    ]
    full_jd = (
        "Responsibilities: Map As-Is and To-Be processes, gather requirements, write BRDs and SOPs, "
        "automate recurring reporting dashboards in Excel and SQL. "
        "Qualifications: 3-5 years of experience as a Business Analyst in enterprise operations."
    )
    sess = _FakeSerpSession([
        _Resp(200, {
            "jobs_results": [
                {
                    "job_id": "gj-tcs-1",
                    "title": "Business Analyst",
                    "company_name": "TCS",
                    "location": "Bengaluru, Karnataka",
                    "description": full_jd,
                    "detected_extensions": {"posted_at": "2 days ago"},
                    "apply_options": [
                        {"title": "LinkedIn", "link": "https://www.linkedin.com/jobs/view/123"},
                        {"title": "TCS Careers", "link": "https://ibegin.tcs.com/jobs/123"},
                    ],
                },
                {
                    "job_id": "gj-ext-2",
                    "title": "Operations Analyst",
                    "company_name": "FreshFin Tech",
                    "location": "Hyderabad, Telangana",
                    "description": full_jd,
                    "detected_extensions": {"posted_at": "1 day ago", "work_from_home": True},
                    "apply_options": [
                        {"title": "FreshFin", "link": "https://careers.freshfin.io/roles/45"},
                    ],
                },
                # Duplicate job_id should dedup cleanly
                {
                    "job_id": "gj-tcs-1",
                    "title": "Business Analyst",
                    "company_name": "TCS",
                    "location": "Bengaluru, Karnataka",
                    "description": full_jd,
                    "detected_extensions": {"posted_at": "2 days ago"},
                    "apply_options": [{"title": "TCS Careers", "link": "https://ibegin.tcs.com/jobs/123"}],
                },
            ]
        })
    ])

    res = serp.run_serpapi_google_jobs(
        registry, session=sess,
        queries=("Business Analyst Bengaluru", "Business Analyst Hyderabad", "Business Analyst Chennai"),
        max_requests_per_run=1, max_requests_per_day=8, now_utc=NOW,
    )
    assert res["accounting"]["total_http_requests"] == 1
    assert res["accounting"]["budget_exhausted"] is True
    assert res["funnel"]["raw_retrieved"] == 3
    assert res["funnel"]["unique_after_dedup"] == 2
    assert res["funnel"]["matched_registry_channel_c"] == 1
    assert res["funnel"]["outside_registry_channel_a"] == 1
    assert res["matched_registry_slugs"] == ["tata_consultancy_services"]

    by_comp = {stub["company_slug"]: raw for stub, raw in res["items"]}
    # Prefers direct employer URL over LinkedIn aggregator
    assert by_comp["tata_consultancy_services"]["apply_url"] == "https://ibegin.tcs.com/jobs/123"
    assert by_comp["tata_consultancy_services"]["source_channel"] == "channel_c_fallback"
    assert by_comp["tata_consultancy_services"]["jd_completeness"] == "full"
    assert by_comp["freshfin_tech"]["source_channel"] == "channel_a_broad"
    assert by_comp["freshfin_tech"]["jd_completeness"] == "full"

    # End-to-end through run_pilot.run() -> computes validated_score & marks TCS FALLBACK_COVERED
    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    dbm.init_db(db_path)
    for e in registry:
        dbm.upsert_employer(db_path, {
            "company_slug": e["company_slug"], "company_name": e["company_name"],
            "ats_platform": "unsupported", "careers_url": e["careers_url"],
            "is_active": 0, "stage_status": "unsupported_ats", "coverage_status": e["coverage_status"],
        })

    state, _, summary = rp.run(
        [], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        verify=lambda u, h: (ng.LINK_VERIFIED, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        scorer=lambda rec, prof: {"status": "scored", "score": 82, "matched_skills": ["BRD", "SQL"], "skill_gaps": [], "rationale": "Strong fit"},
        candidate_profile={"max_acceptable_min_experience_years": 5.5},
        enable_serpapi=True, force_serpapi=True,
        serpapi_fetcher=lambda reg, now_utc=None: res,
    )
    assert summary["shortlisted"] == 2
    assert summary["channel_c_jobs"] == 1
    assert summary["channel_a_jobs"] == 1
    for k, job_row in state["jobs"].items():
        assert job_row["jd_completeness"] == "full"
        assert job_row["validated_score"] == 82

    with dbm._connect(db_path) as conn:
        tcs_cov = conn.execute("SELECT coverage_status FROM employers WHERE company_slug='tata_consultancy_services'").fetchone()[0]
    assert tcs_cov == "FALLBACK_COVERED"


def test_serpapi_2day_rotating_query_pool_and_3days_freshness(monkeypatch):
    monkeypatch.setenv("SERPAPI_API_KEY", "dummy_key")
    even_dt = datetime(2026, 12, 12, 4, 17, tzinfo=timezone.utc)  # tm_yday=346 (even)
    odd_dt = datetime(2026, 12, 13, 4, 17, tzinfo=timezone.utc)   # tm_yday=347 (odd)

    q_even, p_even = serp.select_serpapi_queries(even_dt)
    q_odd, p_odd = serp.select_serpapi_queries(odd_dt)
    assert p_even == "even" and len(q_even) == 7
    assert p_odd == "odd" and len(q_odd) == 7
    assert any("Oracle Business Analyst" in q for q in q_even)
    assert any("CRM Business Analyst" in q for q in q_odd)
    assert all(" OR " not in q for q in (*q_even, *q_odd))

    sess = _FakeSerpSession([_Resp(200, {"jobs_results": []}) for _ in range(10)])
    res = serp.run_serpapi_google_jobs([], session=sess, max_requests_per_run=7, max_requests_per_day=8, now_utc=odd_dt)
    assert res["query_pool"] == "odd"
    assert res["accounting"]["total_http_requests"] == 7
    assert all("chips" not in p for _, p in sess.calls)
    assert all(p.get("gl") == "in" and p.get("engine") == "google_jobs" for _, p in sess.calls)


def test_sp_global_workday_parsing_and_manual_job_ui():
    from scripts import discover_ats as da
    parsed = da.parse_workday_url("https://spgi.wd5.myworkdayjobs.com/SPGI_Careers")
    assert parsed == {
        "host": "spgi.wd5.myworkdayjobs.com",
        "tenant": "spgi",
        "site": "SPGI_Careers",
        "careers_url": "https://spgi.wd5.myworkdayjobs.com/SPGI_Careers",
    }
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    for tok in ("btnAddManualJob", "manualJobModal", "Score with AI", "Save &amp; Sync to Project 74", 'jd_completeness: "manual_full"'):
        assert tok in html, f"Missing manual job feature: {tok}"


def test_cron_delay_safe_serpapi_guard_and_3tier_link_selector(tmp_path):
    # Cron delayed to 05:58 UTC -> still runs because already_ran_today=False!
    assert serp.should_run_serpapi_today(datetime(2026, 12, 15, 5, 58, tzinfo=timezone.utc), already_ran_today=False) is True
    # Already ran today -> skips!
    assert serp.should_run_serpapi_today(datetime(2026, 12, 15, 8, 17, tzinfo=timezone.utc), already_ran_today=True) is False
    # Before 04:00 UTC -> waits for morning slot
    assert serp.should_run_serpapi_today(datetime(2026, 12, 15, 2, 17, tzinfo=timezone.utc), already_ran_today=False) is False

    # DB helper has_serpapi_run_today
    dbp = str(tmp_path / "u.db")
    dbm.init_db(dbp)
    assert dbm.has_serpapi_run_today(dbp, "2026-12-15") is False
    dbm.record_usage_log(dbp, {"run_date": "2026-12-15", "recorded_at": "2026-12-15T05:58:00Z", "serpapi_calls_run": 7})
    assert dbm.has_serpapi_run_today(dbp, "2026-12-15") is True

    # 3-Tier ranking: Workday beats LinkedIn beats Shine
    url, tier, name = serp.select_trusted_apply_url({
        "apply_options": [
            {"title": "Shine", "link": "https://www.shine.com/jobs/ba/123"},
            {"title": "LinkedIn", "link": "https://www.linkedin.com/jobs/view/456"},
            {"title": "S&P Global", "link": "https://spgi.wd5.myworkdayjobs.com/SPGI_Careers/job/333265"},
        ]
    }, company_name="S&P Global")
    assert tier == "direct_ats" and name == "Workday" and "spgi.wd5.myworkdayjobs.com" in url

    # Tier 2 fallback: LinkedIn accepted when Shine + LinkedIn
    url2, tier2, name2 = serp.select_trusted_apply_url({
        "apply_options": [
            {"title": "Shine", "link": "https://www.shine.com/jobs/ba/123"},
            {"title": "LinkedIn", "link": "https://www.linkedin.com/jobs/view/456"},
        ]
    }, company_name="Acme")
    assert tier2 == "trusted_board" and name2 == "LinkedIn"

    # Tier 3 only (Shine / JobLeads / MyInternships) -> strictly REJECTED!
    url3, tier3, _ = serp.select_trusted_apply_url({
        "apply_options": [
            {"title": "Shine", "link": "https://www.shine.com/jobs/ba/123"},
            {"title": "JobLeads", "link": "https://www.jobleads.com/in/job/ba-123"},
        ]
    }, company_name="Acme")
    assert url3 == "" and tier3 == "untrusted"

    # Non-job URLs rejected
    assert serp.is_non_job_url("https://www.naukri.com/jobs-in-bengaluru") is True
    assert serp.is_non_job_url("https://careers.acme.com/job-search") is True
    assert serp.is_non_job_url("https://careers.acme.com/") is True
    assert serp.is_non_job_url("https://careers.acme.com/jobs/12345") is False

    # Workflow failure alert & Studio trust badges
    wf = open(os.path.join(ROOT, ".github", "workflows", "pilot_discovery.yml"), encoding="utf-8").read()
    assert "if: failure()" in wf and "Project 74 run failed" in wf
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    assert "✓ Official Portal" in html and "chkDirectOnly" in html and "Official Careers ↗" in html
