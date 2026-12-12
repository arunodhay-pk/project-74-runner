import json
import os
import sqlite3
from datetime import datetime, timedelta, timezone

import pytest

from scripts import db_manager as dbm
from scripts import normalize_and_gate as ng
from scripts import run_pilot
from scripts import scorer as sc

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 11, 12, 0, tzinfo=timezone.utc)


def load(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return json.load(f)


RULES = load("config/filter_rules.json")
FX = load("tests/fixtures/edge_case_jobs.json")
PROFILE = {
    "max_acceptable_min_experience_years": 5.5,
    "skills": ["Oracle Fusion", "OSVC", "CPQ", "BRDs", "FRDs", "UAT", "SQL", "Power Query", "QlikView"],
    "missing_tools": ["Power BI", "Tableau"],
}


class FakeResp:
    def __init__(self, status_code=200, data=None):
        self.status_code = status_code
        self._data = data

    def json(self):
        return self._data


class FakeSession:
    def __init__(self, responses):
        self._iter = iter(responses)
        self.calls = []

    def post(self, url, **kw):
        self.calls.append((url, kw))
        return next(self._iter)


def gemini_ok(score, matched=None, gaps=None, rationale="Solid fit."):
    payload = {
        "score": score,
        "matched_skills": matched or ["Oracle Fusion", "SQL", "BRDs", "UAT"],
        "skill_gaps": gaps or ["Power BI"],
        "rationale": rationale,
    }
    return FakeResp(200, {"candidates": [{"content": {"parts": [{"text": json.dumps(payload)}]}}]})


# ------------------------------------------------------------------ 1. Seniority filter
@pytest.mark.parametrize("desc,expected", [
    ("Minimum 7.5 year(s) of experience in Business Analysis.", 7.5),
    ("Requires 6+ years of relevant experience in SQL and ERP.", 6.0),
    ("Candidate must have 8-10 yrs of work experience.", 8.0),
    ("3-5 years of experience in reporting and Agile.", 3.0),
    ("Freshers welcome, no prior experience required.", None),
])
def test_extract_min_experience_years(desc, expected):
    assert ng.extract_min_experience_years("Business Analyst", desc) == expected


def test_seniority_exclusion_skips_gemini_call(tmp_path):
    senior_job = dict(FX["jobs"]["fresh_india"], requisition_id="SR-900",
                      description="Minimum 7.5 year(s) of experience in Enterprise BA and Oracle.")
    gemini_calls = []

    def spy_scorer(rec, prof):
        gemini_calls.append(rec["canonical_key"])
        return {"status": "scored", "score": 90, "matched_skills": [], "skill_gaps": [], "rationale": ""}

    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    sent = []
    st, _, summary = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        collectors={"workday": lambda emp, **kw: {"jobs": [senior_job], "errors": [], "status": "OK"}},
        verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        scorer=spy_scorer, candidate_profile=PROFILE,
    )
    assert st["jobs"]["acme::SR-900"]["classification"] == ng.CLS_EXCL_SENIORITY
    assert gemini_calls == []      # Gemini API quota NOT spent
    assert sent == [] and summary["excluded"] == 1


# ------------------------------------------------------------------ 2. Gemini scorer + 75+ gating
def test_gemini_scoring_75_plus_shortlists_and_below_75_silent(tmp_path):
    high_job = dict(FX["jobs"]["fresh_india"], requisition_id="R-HIGH",
                    apply_url="https://jobs.acme.example/job/R-HIGH",
                    description="3+ years experience in Oracle Fusion, BRDs, UAT, SQL.")
    low_job = dict(FX["jobs"]["fresh_india"], requisition_id="R-LOW",
                   apply_url="https://jobs.acme.example/job/R-LOW",
                   description="3+ years experience in Power BI, Tableau, Python.")

    sess = FakeSession([
        gemini_ok(86, ["Oracle Fusion", "BRDs", "SQL", "UAT"], ["Power BI"]),
        gemini_ok(52, ["SQL"], ["Power BI", "Tableau"]),
    ])
    scorer = sc.GeminiScorer(api_key="test-key", model="gemini-3.8-flash", session=sess,
                             sleep=lambda _: None, clock=lambda: 100.0)

    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    sent = []
    st, _, summary = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        collectors={"workday": lambda emp, **kw: {"jobs": [high_job, low_job], "errors": [], "status": "OK"}},
        verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        scorer=scorer, candidate_profile=PROFILE,
    )
    assert summary["scored"] == 2 and summary["shortlisted"] == 1 and summary["below_threshold"] == 1
    assert summary["sent"] == 1 and len(sent) == 1
    assert "Fit Score: <b>86/100</b>" in sent[0]
    assert "Matched: Oracle Fusion, BRDs, SQL" in sent[0]
    assert "Gaps: Power BI" in sent[0]
    assert "R-LOW" not in sent[0]

    # Verify SQLite & SHORTLIST_75_PLUS.md
    with sqlite3.connect(db_path) as conn:
        rows = {r[0]: (r[1], r[2]) for r in conn.execute("SELECT canonical_key, ai_score, alert_status FROM jobs")}
    assert rows["acme::R-HIGH"] == (86.0, "shortlisted")
    assert rows["acme::R-LOW"] == (52.0, "below_threshold")

    md = open(md_path, encoding="utf-8").read()
    assert "AI-Scored 75+ Shortlist (1)" in md
    assert "| 86 |" in md and "R-LOW" not in md


# ------------------------------------------------------------------ 3. Caching + 429 pending_score
def test_score_cached_across_repeated_runs_and_429_pending_score(tmp_path):
    job = dict(FX["jobs"]["fresh_india"], requisition_id="R-CACHE",
               apply_url="https://jobs.acme.example/job/R-CACHE",
               description="4 years experience in Oracle Fusion, BRDs, SQL.")

    # Run 1: Gemini returns 429 across all 4 cascade models -> stored as pending_score, no Telegram alert
    sess_429 = FakeSession([FakeResp(429, {}), FakeResp(429, {}), FakeResp(429, {}), FakeResp(429, {})])
    scorer_429 = sc.GeminiScorer(api_key="test-key", session=sess_429, sleep=lambda _: None, clock=lambda: 0.0)
    db_path = str(tmp_path / "p74.db")
    sql_path = str(tmp_path / "project74.sql")
    md_path = str(tmp_path / "SHORTLIST_75_PLUS.md")
    sent = []
    _, _, s1 = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
        collectors={"workday": lambda emp, **kw: {"jobs": [job], "errors": [], "status": "OK"}},
        verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db_path, sql_path=sql_path, md_path=md_path,
        scorer=scorer_429, candidate_profile=PROFILE,
    )
    assert s1["pending_score"] == 1 and s1["sent"] == 0 and sent == []

    # Run 2 (reloaded from project74.sql): Gemini succeeds with 82 -> shortlisted & alerted
    db2 = str(tmp_path / "p74_run2.db")
    dbm.load_db_from_sql(sql_path, db2)
    sess_ok = FakeSession([gemini_ok(82, ["Oracle Fusion", "BRDs", "SQL"], [])])
    scorer_ok = sc.GeminiScorer(api_key="test-key", session=sess_ok, sleep=lambda _: None, clock=lambda: 0.0)
    _, _, s2 = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW + timedelta(hours=2),
        collectors={"workday": lambda emp, **kw: {"jobs": [job], "errors": [], "status": "OK"}},
        verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db2, sql_path=sql_path, md_path=md_path,
        scorer=scorer_ok, candidate_profile=PROFILE,
    )
    assert s2["scored"] == 1 and s2["shortlisted"] == 1 and s2["sent"] == 1 and len(sess_ok.calls) == 1

    # Run 3 (reloaded from project74.sql): same fingerprint already scored -> Gemini NOT called again!
    db3 = str(tmp_path / "p74_run3.db")
    dbm.load_db_from_sql(sql_path, db3)
    sess_fail = FakeSession([])  # would raise StopIteration if called
    scorer_fail = sc.GeminiScorer(api_key="test-key", session=sess_fail, sleep=lambda _: None, clock=lambda: 0.0)
    _, _, s3 = run_pilot.run(
        [FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW + timedelta(hours=4),
        collectors={"workday": lambda emp, **kw: {"jobs": [job], "errors": [], "status": "OK"}},
        verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
        send=lambda t: sent.append(t) or (True, "ok"),
        db_path=db3, sql_path=sql_path, md_path=md_path,
        scorer=scorer_fail, candidate_profile=PROFILE,
    )
    assert s3["scored"] == 0 and s3["sent"] == 0 and s3["duplicate"] == 1 and len(sess_fail.calls) == 0


def test_gemini_scorer_pacing_and_missing_key():
    sleeps = []
    t = [100.0]

    def fake_sleep(sec):
        sleeps.append(sec)
        t[0] += sec

    sess = FakeSession([gemini_ok(80), gemini_ok(70)])
    scorer = sc.GeminiScorer(api_key="k", session=sess, sleep=fake_sleep, clock=lambda: t[0])
    r1 = scorer.score_job({"title": "BA", "description": "x"}, PROFILE)
    r2 = scorer.score_job({"title": "BA", "description": "y"}, PROFILE)
    assert r1["score"] == 80.0 and r2["score"] == 70.0
    assert sleeps == [sc.MIN_INTERVAL_SECONDS]

    no_key = sc.GeminiScorer(api_key="", session=sess, sleep=lambda _: None)
    assert no_key.score_job({"title": "BA"}, PROFILE)["status"] == "pending_score"


def test_gemini_cascade_failover_order():
    sleeps = []
    sess = FakeSession([
        FakeResp(503, {}),
        FakeResp(404, {}),
        FakeResp(429, {}),
        gemini_ok(84, ["Oracle Fusion", "BRDs", "SQL"], ["Power BI"]),
    ])
    scorer = sc.GeminiScorer(api_key="k", session=sess, sleep=sleeps.append, clock=lambda: 0.0)
    res = scorer.score_job({"title": "Business Analyst", "description": "Oracle Fusion + SQL"}, PROFILE)

    assert res["status"] == "scored" and res["score"] == 84.0
    assert sleeps == []  # instant failover across cascade models
    assert len(sess.calls) == 4
    assert "gemini-3.5-flash-lite:generateContent" in sess.calls[0][0]
    assert "gemini-4-hydrogen:generateContent" in sess.calls[1][0]
    assert "gemini-3.1-flash-lite:generateContent" in sess.calls[2][0]
    assert "gemini-3.8-flash:generateContent" in sess.calls[3][0]
    gen_cfg = sess.calls[0][1]["json"]["generationConfig"]
    assert gen_cfg == {"responseMimeType": "application/json", "thinkingConfig": {"thinkingLevel": "LOW"}}
