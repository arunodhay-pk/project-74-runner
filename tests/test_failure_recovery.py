import copy
import json
import logging
import os
from datetime import datetime, timedelta, timezone

import pytest
import requests

from scripts import normalize_and_gate as ng
from scripts import run_pilot
from scripts import state_manager as sm
from scripts import telegram_notifier as tn
from scripts.collectors import enterprise_portal, greenhouse, lever

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


def load(rel):
    with open(os.path.join(ROOT, rel), encoding="utf-8") as f:
        return json.load(f)


RULES = load("config/filter_rules.json")
FX = load("tests/fixtures/edge_case_jobs.json")
CFG = {e["company_slug"]: e for e in load("config/pilot_employers.json")["employers"]}


def _plain(e):
    e = dict(e)
    e.pop("location_facet", None)
    e["search_terms"] = ["analyst"]
    return e


EMPS = {k: _plain(v) for k, v in CFG.items()}


# ------------------------------------------------------------------ fake HTTP
class Resp:
    def __init__(self, status=200, data=None, text=None, headers=None):
        self.status_code, self._data, self.headers = status, data, headers or {}
        self.text = text if text is not None else json.dumps(data)

    def json(self):
        if self._data is None:
            raise ValueError("bad json")
        return self._data


class Session:
    def __init__(self, handler):
        self.handler, self.calls = handler, []

    def request(self, method, url, **kw):
        self.calls.append((method, url, kw))
        return self.handler(method, url, kw, len(self.calls))

    post = lambda self, url, **kw: self.request("POST", url, **kw)


def workday_handler(total=40, fail_page=None):
    def h(method, url, kw, n):
        assert kw["allow_redirects"] is False
        if method == "POST":
            off = kw["json"]["offset"]
            if fail_page is not None and off >= fail_page * 20:
                return Resp(500, None)
            posts = [{"title": f"Data Analyst {off + i}", "externalPath": f"/job/X/Data-Analyst_{off + i}",
                      "locationsText": "Hyderabad", "bulletFields": [f"JR{off + i}"]}
                     for i in range(min(20, total - off))]
            return Resp(200, {"total": total, "jobPostings": posts})
        rid = url.rsplit("_", 1)[1]
        return Resp(200, {"jobPostingInfo": {"startDate": "2026-12-05", "jobReqId": f"JR{rid}",
                                              "country": {"descriptor": "India"}, "location": "Hyderabad",
                                              "externalUrl": f"https://x/{rid}", "jobDescription": "<p>hi</p>"}})
    return h


NOSLEEP = lambda s: None


# ------------------------------------------------------------------ collectors
def test_workday_full_pagination_ok():
    emp = dict(EMPS["genpact"], max_pages=5, max_detail_fetches=100)
    res = enterprise_portal.collect(emp, session=Session(workday_handler(40)), sleep=NOSLEEP)
    assert res["status"] == "OK" and len(res["jobs"]) == 40
    assert res["jobs"][0]["posted_date_raw"] == "2026-12-05" and res["jobs"][0]["country"] == "India"


def test_workday_incomplete_pagination_marks_scan_incomplete():
    emp = dict(EMPS["genpact"], max_pages=5, max_detail_fetches=100)
    res = enterprise_portal.collect(emp, session=Session(workday_handler(60, fail_page=1)), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE" and len(res["jobs"]) == 20


def test_workday_page_cap_hit_marks_incomplete():
    emp = dict(EMPS["genpact"], max_pages=1, max_detail_fetches=100)
    res = enterprise_portal.collect(emp, session=Session(workday_handler(60)), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE" and any("cap" in e for e in res["errors"])


def test_http_429_retry_after_honoured_then_ok():
    sleeps = []

    def h(method, url, kw, n):
        return Resp(429, None, headers={"Retry-After": "7"}) if n == 1 else Resp(200, {"jobs": []})
    res = greenhouse.collect({"company_slug": "x"}, session=Session(h), sleep=sleeps.append)
    assert res["status"] == "OK" and sleeps == [5.0]  # capped at 5s

    sleeps2 = []
    s_always = Session(lambda *a: Resp(429, None, headers={"Retry-After": "3"}))
    res2 = greenhouse.collect({"company_slug": "x"}, session=s_always, sleep=sleeps2.append)
    assert res2["status"] == "SCAN_INCOMPLETE" and sleeps2 == [3.0] and len(s_always.calls) == 2  # max 1 retry


def test_timeout_marks_incomplete():
    def h(*a):
        raise requests.Timeout()
    res = lever.collect({"company_slug": "x"}, session=Session(h), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE" and res["jobs"] == []


def test_malformed_json_marks_incomplete():
    res = greenhouse.collect({"company_slug": "x"}, session=Session(lambda *a: Resp(200, None, text="<html>")), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE"


def test_lever_pagination_and_cap():
    full = [{"id": str(i), "text": "Business Analyst", "hostedUrl": "https://jobs.lever.co/x/%d" % i,
             "categories": {"location": "Pune"}, "createdAt": 1764806400000, "descriptionPlain": "d"} for i in range(100)]
    res = lever.collect({"company_slug": "x", "date_field_type": "posted_date", "max_pages": 2},
                        session=Session(lambda *a: Resp(200, full)), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE" and len(res["jobs"]) == 200


def test_oracle_pagination():
    def h(method, url, kw, n):
        off = int(kw["params"]["finder"].split("offset=")[1].split(",")[0])
        reqs = [{"Id": str(off + i), "Title": "BI Analyst", "PostedDate": "2026-12-05",
                 "PrimaryLocationCountry": "IN", "PrimaryLocation": "Pune, India"} for i in range(min(25, 30 - off))]
        return Resp(200, {"items": [{"TotalJobsCount": 30, "requisitionList": reqs}]})
    res = enterprise_portal.collect(EMPS["jpmorganchase"], session=Session(h), sleep=NOSLEEP)
    assert res["status"] == "OK" and len(res["jobs"]) == 30


def test_employer_errors_isolated(tmp_path):
    good = dict(EMPS["genpact"])
    bad = dict(EMPS["fractal"])

    def coll(emp, **kw):
        if emp["company_slug"] == "fractal":
            raise RuntimeError("boom")
        return {"jobs": [], "errors": [], "status": "OK"}
    _, health, _ = run_pilot.run([bad, good], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
                                 collectors={"workday": coll})
    assert health["employers"]["fractal"]["status"] == "SCAN_INCOMPLETE"
    assert health["employers"]["genpact"]["status"] == "OK"


# ------------------------------------------------------------------ telegram sending
def tg_session(statuses):
    it = iter(statuses)

    def h(method, url, kw, n):
        s = next(it)
        if isinstance(s, Exception):
            raise s
        return s
    return Session(h)


def test_telegram_429_retry_after_then_ok():
    sleeps = []
    s = tg_session([Resp(429, {"parameters": {"retry_after": 11}}), Resp(200, {"ok": True})])
    assert tn.send_message("123456:ABCDEFGHIJKLMN", "1", "hi", session=s, sleep=sleeps.append) == (True, "ok")
    assert sleeps == [11.0]


def test_telegram_5xx_three_attempts_then_fail():
    s = tg_session([Resp(502, {}), Resp(503, {}), Resp(500, {})])
    ok, detail = tn.send_message("123456:ABCDEFGHIJKLMN", "1", "hi", session=s, sleep=NOSLEEP)
    assert not ok and len(s.calls) == 3


def test_telegram_timeout_then_ok():
    s = tg_session([requests.Timeout(), Resp(200, {})])
    assert tn.send_message("t", "1", "hi", session=s, sleep=NOSLEEP)[0] is True


def test_telegram_4xx_not_retried():
    s = tg_session([Resp(400, {})])
    assert tn.send_message("t", "1", "hi", session=s, sleep=NOSLEEP)[0] is False and len(s.calls) == 1


def test_log_redaction(caplog):
    token = "123456789:AAEhBOweik6ad9r_QXMENQjcrjJe8aTUvZA"
    assert token not in tn.redact(f"POST https://api.telegram.org/bot{token}/sendMessage failed")
    assert "SECRETVALUE" not in tn.redact("Authorization: Bearer SECRETVALUE")
    f = run_pilot.RedactFilter()
    rec = logging.LogRecord("x", logging.ERROR, "p", 1, "url bot%s/x", (token,), None)
    f.filter(rec)
    assert token not in rec.getMessage()


# ------------------------------------------------------------------ state helpers
def mk(name="fresh_india", cls=ng.CLS_ALERT, now=NOW, **over):
    raw = dict(FX["jobs"][name]); raw.update(over)
    r = ng.classify(ng.normalize_job(raw, FX["employer"], RULES, now), RULES, now)
    r["classification"] = cls
    r["link_status"] = ng.LINK_VERIFIED
    return r


def test_dlq_backoff_formula():
    hrs = [(sm.dlq_backoff(n, NOW) - NOW).total_seconds() / 3600 for n in (1, 2, 3, 4, 7)]
    assert hrs == [6, 12, 24, 24, 24]


def test_mark_failed_sets_dlq_and_backoff():
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    e = st["jobs"]["acme::R-100"]
    sm.mark_failed(e, NOW)
    assert e["state"] == "dlq_retryable" and e["dlq_retry_count"] == 1 and e["failed_attempts"] == 3
    assert e["next_retry_at"] == sm.iso(NOW + timedelta(hours=6))
    sm.mark_failed(e, NOW)
    assert e["next_retry_at"] == sm.iso(NOW + timedelta(hours=12))
    assert sm.due_entries(st, NOW) == []
    assert sm.due_entries(st, NOW + timedelta(hours=13)) == ["acme::R-100"]


def test_bounded_manual_replay():
    st = sm.empty_state()
    for i in range(8):
        sm.upsert_record(st, mk(requisition_id=f"R{i}", apply_url=f"https://jobs.acme.example/j/{i}"), NOW)
        sm.mark_failed(st["jobs"][f"acme::R{i}"], NOW)
    assert sm.due_entries(st, NOW) == []
    assert len(sm.due_entries(st, NOW, replay_batch=99)) == 5
    assert len(sm.due_entries(st, NOW, replay_batch=2)) == 2
    assert sm.due_entries(st, NOW, replay_key="acme::R3") == ["acme::R3"]


def test_two_phase_pending_has_minimal_payload():
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    e = st["jobs"]["acme::R-100"]
    assert e["state"] == "notification_pending"
    p = e["notification_payload"]
    assert set(p) >= {"event_id", "title", "apply_url", "verified_careers_url"}
    assert not any(k in p for k in ("description", "email", "phone", "resume"))


def test_payload_cleared_after_alert_sent():
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    e = st["jobs"]["acme::R-100"]
    sm.mark_sent(e)
    assert e["state"] == "alert_sent" and e["notification_payload"] is None


def test_same_fingerprint_monotonic_merge():
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    pending = copy.deepcopy(st["jobs"]["acme::R-100"])
    sent = copy.deepcopy(pending); sm.mark_sent(sent)
    dlq = copy.deepcopy(pending); sm.mark_failed(dlq, NOW)
    disc = copy.deepcopy(pending); disc["state"] = "discovered"
    for a, b in ((pending, sent), (sent, pending), (dlq, sent), (disc, dlq), (dlq, pending)):
        m = sm.merge_entries(a, b)
        want = max((a, b), key=lambda x: sm.RANK[x["state"]])["state"]
        assert m["state"] == want
    assert sm.merge_entries(pending, sent)["notification_payload"] is None


def test_f1_to_f2_update_creates_new_pending_event():
    st = sm.empty_state()
    sm.upsert_record(st, mk(), NOW)
    e = st["jobs"]["acme::R-100"]; sm.mark_sent(e); f1 = e["fingerprint"]
    act = sm.upsert_record(st, mk(title="Business Analyst II"), NOW + timedelta(hours=1))
    assert act == "updated" and e["fingerprint"] != f1 and f1 in e["alerted_fingerprints"]
    assert e["state"] == "notification_pending" and e["notification_payload"]["title"] == "Business Analyst II"
    assert sm.upsert_record(st, mk(title="Business Analyst II"), NOW + timedelta(hours=2)) == "duplicate"


def test_f3_supersedes_pending_f2():
    st = sm.empty_state()
    sm.upsert_record(st, mk(), NOW)
    sm.upsert_record(st, mk(title="BA F2"), NOW + timedelta(hours=1))
    act = sm.upsert_record(st, mk(title="BA F3"), NOW + timedelta(hours=2))
    e = st["jobs"]["acme::R-100"]
    assert act == "superseded_pending" and e["notification_payload"]["title"] == "BA F3"
    assert len(sm.due_entries(st, NOW + timedelta(hours=3))) == 1  # only F3 is alerted
    assert e["event_id"] == ng.compute_event_id("acme::R-100", e["fingerprint"])


def test_corrupt_state_recovery(tmp_path):
    p = str(tmp_path / "seen_jobs.json")
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    sm.save_state(p, st); sm.save_state(p, st)  # second save creates .bak
    open(p, "w").write("{corrupt")
    got, rec = sm.load_state(p)
    assert rec == "backup" and "acme::R-100" in got["jobs"]
    os.remove(p + ".bak")
    open(p, "w").write("{corrupt")
    got, rec = sm.load_state(p)
    assert rec == "empty" and got["jobs"] == {}


def test_terminal_at_immutable_and_60_day_prune():
    st = sm.empty_state()
    ex = mk("non_india", ng.CLS_EXCL_NON_INDIA)
    sm.upsert_record(st, ex, NOW)
    e = st["jobs"][ex["canonical_key"]]; t0 = e["terminal_at"]
    assert t0 == sm.iso(NOW)
    sm.upsert_record(st, ex, NOW + timedelta(days=30))
    assert e["terminal_at"] == t0                               # immutable
    assert sm.prune(st, NOW + timedelta(days=59)) == []
    assert sm.prune(st, NOW + timedelta(days=61)) == [ex["canonical_key"]]
    assert ex["canonical_key"] not in st["jobs"]


def test_non_terminal_never_pruned():
    st = sm.empty_state(); sm.upsert_record(st, mk(), NOW)
    assert sm.prune(st, NOW + timedelta(days=400)) == []


def test_reopen_after_60_days_resets_terminal_at():
    st = sm.empty_state()
    closed = mk(cls=ng.CLS_CLOSED, status="closed")
    sm.upsert_record(st, closed, NOW)
    e = st["jobs"]["acme::R-100"]
    assert e["terminal_at"] == sm.iso(NOW)
    later = NOW + timedelta(days=70)   # past 60 days but not yet pruned
    act = sm.upsert_record(st, mk(), later)
    assert act == "updated" and e["terminal_at"] is None
    assert sm.prune(st, later + timedelta(days=1)) == []
    assert e["state"] == "notification_pending"


# ------------------------------------------------------------------ full run: checkpoints
def one_job_collector(emp, **kw):
    return {"jobs": [dict(FX["jobs"]["fresh_india"])], "errors": [], "status": "OK"}


def run_once(tmp_path, send, checkpoint=None, now=NOW, state=None):
    return run_pilot.run([FX["employer"]], RULES, str(tmp_path / "seen.json"), str(tmp_path / "health.json"), now,
                         collectors={"workday": one_job_collector},
                         verify=lambda url, allow: (ng.LINK_VERIFIED, "ok"), send=send, checkpoint=checkpoint)


def test_checkpoint1_failure_aborts_alerting(tmp_path):
    sent = []

    def ck(phase):
        if phase == "1":
            raise sm.CheckpointError("push failed")
    _, _, summary = run_once(tmp_path, lambda t: sent.append(t) or (True, "ok"), ck)
    assert summary["alerts_aborted"] is True and sent == []


def test_happy_path_then_no_duplicate_alert(tmp_path):
    sent = []
    send = lambda t: sent.append(t) or (True, "ok")
    st, _, s1 = run_once(tmp_path, send)
    assert s1["sent"] == 1 and len(sent) == 1
    e = st["jobs"]["acme::R-100"]
    assert e["state"] == "alert_sent" and e["notification_payload"] is None
    _, _, s2 = run_once(tmp_path, send, now=NOW + timedelta(hours=1))
    assert len(sent) == 1 and s2["duplicate"] == 1


def test_telegram_ok_checkpoint2_fail_then_merge_keeps_alert_sent(tmp_path):
    seen_phases = []

    def ck(phase):
        seen_phases.append(phase)
        if phase == "2":
            raise sm.CheckpointError("push failed")
    st, _, s = run_once(tmp_path, lambda t: (True, "ok"), ck)
    assert s["sent"] == 1 and s["checkpoint2_failed"] is True and seen_phases == ["1", "2"]
    assert st["jobs"]["acme::R-100"]["state"] == "alert_sent"
    # remote branch still holds checkpoint-1 (pending); monotonic merge must not regress
    remote = sm.empty_state(); sm.upsert_record(remote, mk(), NOW)
    merged = sm.merge_states(remote, st)
    assert merged["jobs"]["acme::R-100"]["state"] == "alert_sent"


def test_send_failure_goes_to_dlq(tmp_path):
    st, _, s = run_once(tmp_path, lambda t: (False, "http 500"))
    e = st["jobs"]["acme::R-100"]
    assert s["failed"] == 1 and e["state"] == "dlq_retryable" and e["notification_payload"]


def test_health_and_state_written(tmp_path):
    run_once(tmp_path, lambda t: (True, "ok"))
    assert json.load(open(tmp_path / "health.json"))["employers"]["acme"]["status"] == "OK"
    assert json.load(open(tmp_path / "seen.json"))["schema_version"] == "1.0"


# ------------------------------------------------------------------ round-2 changes
def test_city_only_never_location_india_without_country():
    assert ng.gate_location("Hyderabad", None, RULES) == "unknown"
    assert ng.gate_location("Pune", "", RULES) == "unknown"
    assert ng.gate_location("Chennai, India", None, RULES) == "india"
    assert ng.gate_location("Bengaluru", "India", RULES) == "india"
    assert ng.gate_location("Bengaluru", "Germany", RULES) == "non_india"


def test_city_only_stays_review_needed():
    raw = dict(FX["jobs"]["fresh_india"], location_text="Chennai", country=None)
    r = ng.classify(ng.normalize_job(raw, FX["employer"], RULES, NOW), RULES, NOW)
    assert r["classification"] == ng.CLS_REVIEW and r["location_gate"] == "unknown"


def test_role_filter_runs_before_detail_fetch_and_bullet_fallback():
    def h(method, url, kw, n):
        if method == "POST":
            return Resp(200, {"total": 2, "jobPostings": [
                {"title": "Senior Java Engineer", "externalPath": "/job/A/Java_1", "bulletFields": ["J1", "Pune"]},
                {"title": "Business Analyst", "externalPath": "/job/B/BA_2", "bulletFields": ["B2", "Navi Mumbai"]}]})
        return Resp(200, {"jobPostingInfo": {"startDate": "2026-12-05"}})  # detail without location/country
    s = Session(h)
    emp = dict(EMPS["accenture"], max_pages=1, max_detail_fetches=10)
    res = enterprise_portal.collect(emp, session=s, sleep=NOSLEEP,
                                    title_filter=lambda t: ng.gate_role(t, RULES))
    details = [c for c in s.calls if c[0] == "GET"]
    assert len(details) == 1 and "BA_2" in details[0][1]          # Java role never fetched
    assert [j["title"] for j in res["jobs"]] == ["Business Analyst"]
    assert res["jobs"][0]["location_text"] == "Navi Mumbai"        # fallback location
    assert res["jobs"][0]["country"] is None                       # country NOT assumed


def test_detail_cap_still_marks_scan_incomplete():
    emp = dict(EMPS["genpact"], max_pages=5, max_detail_fetches=5)
    res = enterprise_portal.collect(emp, session=Session(workday_handler(20)), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE" and any("detail cap" in e for e in res["errors"])


def test_max_alerts_caps_first_batch_standard_first(tmp_path):
    jobs = [dict(FX["jobs"]["fresh_india"], requisition_id=f"R{i}", apply_url=f"https://jobs.acme.example/j/{i}")
            for i in range(6)]
    jobs.append(dict(FX["jobs"]["missing_date"]))  # review item
    coll = lambda emp, **kw: {"jobs": jobs, "errors": [], "status": "OK"}
    sent = []
    st, _, s = run_pilot.run([FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
                             collectors={"workday": coll}, verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
                             send=lambda t: sent.append(t) or (True, "ok"), max_alerts=3)
    assert s["sent"] == 3 and all("[REVIEW NEEDED]" not in t for t in sent)
    pending = [e for e in st["jobs"].values() if e["state"] == "notification_pending"]
    assert len(pending) == 4   # remainder stays queued for later runs


# ------------------------------------------------------------------ round-3: South India + India-Remote
@pytest.mark.parametrize("text,country,expected", [
    ("Bengaluru", "India", "india"), ("Hyderabad, Telangana", "India", "india"),
    ("Kochi", "India", "india"), ("Cochin, India", None, "india"), ("Trivandrum", "India", "india"),
    ("Visakhapatnam", "India", "india"), ("Mangaluru", "India", "india"), ("Mysuru", "India", "india"),
    ("Coimbatore", "India", "india"),
    ("Remote - India", "India", "india"), ("India (Remote)", None, "india"),
    ("Gurugram", "India", "out_of_region"), ("Kolkata", "India", "out_of_region"),
    ("Noida, India", None, "out_of_region"), ("Mumbai", "India", "out_of_region"),
    ("Pune", "India", "out_of_region"), ("Delhi, India", None, "out_of_region"),
    ("Remote - Gurugram, India", None, "out_of_region"),
    ("Remote", None, "unknown"), ("Bengaluru", None, "unknown"), ("India", "India", "unknown"),
    ("Remote", "United States", "non_india"), ("Chennai", "Singapore", "non_india"),
])
def test_south_india_and_india_remote_only(text, country, expected):
    assert ng.gate_location(text, country, RULES) == expected


def test_north_india_excluded_region_and_india_remote_passes():
    def cls(name):
        return ng.classify(ng.normalize_job(dict(FX["jobs"][name]), FX["employer"], RULES, NOW), RULES, NOW)
    assert cls("north_india")["classification"] == ng.CLS_EXCL_REGION
    assert cls("india_remote")["classification"] == ng.CLS_ALERT


def test_reclassify_unsent_demotes_but_never_touches_sent():
    st = sm.empty_state()
    sm.upsert_record(st, mk(), NOW)
    e = st["jobs"]["acme::R-100"]
    rec = {"classification": ng.CLS_EXCL_REGION, "reasons": ["x"]}
    assert sm.reclassify_unsent(e, rec, NOW) is True
    assert e["state"] == "discovered" and e["notification_payload"] is None and e["terminal_at"]
    assert sm.due_entries(st, NOW) == []
    st2 = sm.empty_state(); sm.upsert_record(st2, mk(), NOW)
    e2 = st2["jobs"]["acme::R-100"]; sm.mark_sent(e2)
    assert sm.reclassify_unsent(e2, rec, NOW) is False and e2["state"] == "alert_sent"


def test_queue_sweep_drops_north_india_before_sending(tmp_path):
    st = sm.empty_state()
    north = mk(requisition_id="N1", apply_url="https://jobs.acme.example/n1", location_text="Gurugram")
    south = mk(requisition_id="S1", apply_url="https://jobs.acme.example/s1", location_text="Chennai")
    sm.upsert_record(st, north, NOW); sm.upsert_record(st, south, NOW)
    sm.save_state(str(tmp_path / "s.json"), st)
    sent = []
    coll = lambda emp, **kw: {"jobs": [], "errors": [], "status": "OK"}
    out, _, s = run_pilot.run([FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
                              collectors={"workday": coll}, send=lambda t: sent.append(t) or (True, "ok"),
                              standard_only=True)
    assert s["sent"] == 1 and "Chennai" in sent[0] and "Gurugram" not in sent[0]
    assert out["jobs"]["acme::N1"]["classification"] == ng.CLS_EXCL_REGION


def test_standard_only_holds_review_items(tmp_path):
    jobs = [dict(FX["jobs"]["fresh_india"]), dict(FX["jobs"]["missing_date"])]
    coll = lambda emp, **kw: {"jobs": jobs, "errors": [], "status": "OK"}
    sent = []
    _, _, s = run_pilot.run([FX["employer"]], RULES, str(tmp_path / "s.json"), str(tmp_path / "h.json"), NOW,
                            collectors={"workday": coll}, verify=lambda u, a: (ng.LINK_VERIFIED, "ok"),
                            send=lambda t: sent.append(t) or (True, "ok"), standard_only=True)
    assert s["sent"] == 1 and "[REVIEW NEEDED]" not in sent[0]


def test_multi_term_dedup_and_relevance_early_stop():
    calls = {"n": 0}

    def h(method, url, kw, n):
        if method == "GET":
            return Resp(200, {"jobPostingInfo": {"startDate": "2026-12-05", "country": {"descriptor": "India"}, "location": "Chennai"}})
        calls["n"] += 1
        off, term = kw["json"]["offset"], kw["json"]["searchText"]
        if off == 0:   # page 1: one relevant (shared by every term), rest irrelevant
            posts = [{"title": "Business Analyst", "externalPath": "/job/C/BA_1", "bulletFields": ["BA1", "Chennai"]}]
        else:          # page 2 would be irrelevant only -> loop must stop after it, not paginate to total
            posts = [{"title": "Java Developer", "externalPath": f"/job/C/J_{off}", "bulletFields": ["J", "Pune"]}]
        return Resp(200, {"total": 2000, "jobPostings": posts})
    emp = dict(EMPS["accenture"], search_terms=["business analyst", "data analyst"], max_pages=5, page_size=1)
    res = enterprise_portal.collect(emp, session=Session(h), sleep=NOSLEEP, title_filter=lambda t: ng.gate_role(t, RULES))
    assert [j["requisition_id"] for j in res["jobs"]] == ["BA1"]        # de-duplicated across terms
    assert calls["n"] == 4 and res["status"] == "OK"                    # 2 terms x 2 pages, stopped early


def test_location_prefilter_skips_detail_for_north_india():
    s = Session(lambda m, u, kw, n: Resp(200, {"total": 2, "jobPostings": [
        {"title": "Business Analyst", "externalPath": "/job/G/BA_1", "bulletFields": ["B1", "Gurugram"]},
        {"title": "Business Analyst", "externalPath": "/job/H/BA_2", "bulletFields": ["B2", "Hyderabad"]}]}) if m == "POST"
        else Resp(200, {"jobPostingInfo": {"startDate": "2026-12-05", "country": {"descriptor": "India"}, "location": "Hyderabad"}}))
    emp = dict(EMPS["accenture"], search_terms=["business analyst"], max_pages=1)
    lf = lambda text: ng.gate_location(f"{text}, India", None, RULES) != "out_of_region"
    res = enterprise_portal.collect(emp, session=s, sleep=NOSLEEP, location_filter=lf)
    assert [j["requisition_id"] for j in res["jobs"]] == ["B2"]
    assert len([c for c in s.calls if c[0] == "GET"]) == 1


def test_workday_location_facet_resolved_at_runtime_and_applied():
    facets = {"facets": [{"facetParameter": "locationMainGroup", "values": [{"facetParameter": "locations", "values": [
        {"descriptor": "1401-G-India: Hyderabad", "id": "H1"}, {"descriptor": "1401-G-India: Gurgaon", "id": "G1"},
        {"descriptor": "Hyderabad, USA", "id": "X1"}, {"descriptor": "1401-G-India: Chennai", "id": "C1"}]}]}],
        "total": 0, "jobPostings": []}
    s = Session(lambda m, u, kw, n: Resp(200, facets))
    emp = dict(CFG["genpact"], search_terms=["analyst"], max_pages=1)
    enterprise_portal.collect(emp, session=s, sleep=NOSLEEP)
    applied = s.calls[1][2]["json"]["appliedFacets"]
    assert applied == {"locations": ["C1", "H1"]}


def test_workday_location_facet_failure_marks_incomplete():
    s = Session(lambda m, u, kw, n: Resp(200, {"facets": [], "total": 0, "jobPostings": []}))
    res = enterprise_portal.collect(dict(CFG["genpact"], search_terms=["analyst"], max_pages=1), session=s, sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE"


def test_oracle_sends_location_id_and_expand():
    s = Session(lambda m, u, kw, n: Resp(200, {"items": [{"TotalJobsCount": 0, "requisitionList": []}]}))
    enterprise_portal.collect(dict(CFG["jpmorganchase"], search_terms=["business analyst"]), session=s, sleep=NOSLEEP)
    p = s.calls[0][2]["params"]
    assert "locationId=300000000289360" in p["finder"] and p["expand"] == "requisitionList.secondaryLocations"


# ------------------------------------------------------------------ round-4: Dec-9 root-cause fixes
def test_detail_429_skips_stripped_record_emission():
    def h(method, url, kw, n):
        if method == "POST":
            return Resp(200, {"total": 3, "jobPostings": [
                {"title": "Data Analyst", "externalPath": "/job/B/DA_2", "locationsText": "Bengaluru",
                 "postedOn": "Posted 2 Days Ago", "bulletFields": ["SR-46930"]},
                {"title": "Business Analyst", "externalPath": "/job/A/BA_1", "locationsText": "Amsterdam",
                 "postedOn": "Posted 2 Days Ago", "bulletFields": ["SR-46929"]},
                {"title": "BI Analyst", "externalPath": "/job/C/BI_3", "locationsText": "Chennai",
                 "postedOn": "Posted 2 Days Ago", "bulletFields": ["SR-46931"]}]})
        if "BA_1" in url:
            return Resp(429, None, headers={"Retry-After": "1"})
        return Resp(200, {"jobPostingInfo": {"startDate": "2026-12-07", "jobReqId": "SR-46930",
                                             "country": {"descriptor": "India"}, "location": "Bengaluru"}})
    s = Session(h)
    emp = dict(EMPS["fractal"], search_terms=["analyst"], max_pages=1, max_detail_fetches=10)
    res = enterprise_portal.collect(emp, session=s, sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE"
    assert any("detail:HTTP 429" in e for e in res["errors"])
    # SR-46929 failed detail fetch -> MUST NOT be emitted as a stripped skeleton record
    # SR-46931 came after 429 -> fail-fast stops further detail calls for this employer
    assert [j["requisition_id"] for j in res["jobs"]] == ["SR-46930"]
    assert not any("BI_3" in c[1] for c in s.calls)


def test_known_keys_skips_workday_detail_fetch():
    def h(method, url, kw, n):
        if method == "POST":
            return Resp(200, {"total": 2, "jobPostings": [
                {"title": "Business Analyst", "externalPath": "/job/A/BA_OLD", "locationsText": "Bengaluru",
                 "bulletFields": ["R-OLD"]},
                {"title": "Business Analyst", "externalPath": "/job/B/BA_NEW", "locationsText": "Chennai",
                 "bulletFields": ["R-NEW"]}]})
        return Resp(200, {"jobPostingInfo": {"startDate": "2026-12-10", "jobReqId": "R-NEW",
                                             "country": {"descriptor": "India"}, "location": "Chennai"}})
    s = Session(h)
    emp = dict(EMPS["accenture"], search_terms=["business analyst"], max_pages=1)
    res = enterprise_portal.collect(emp, session=s, sleep=NOSLEEP, known_keys={"accenture::R-OLD"})
    detail_urls = [c[1] for c in s.calls if c[0] == "GET"]
    assert len(detail_urls) == 1 and "BA_NEW" in detail_urls[0]
    assert [j["requisition_id"] for j in res["jobs"]] == ["R-NEW"]


def test_detail_cap_skips_stripped_record_emission():
    emp = dict(EMPS["genpact"], max_pages=5, max_detail_fetches=5)
    res = enterprise_portal.collect(emp, session=Session(workday_handler(20)), sleep=NOSLEEP)
    assert res["status"] == "SCAN_INCOMPLETE"
    assert len(res["jobs"]) == 5


def test_alerted_fingerprints_blocks_oscillation_duplicates(tmp_path):
    # F1 alerted -> F2 (excluded_non_india) -> F1 again: F1 must NOT re-alert!
    st = sm.empty_state()
    f1 = mk(requisition_id="SR-1", title="Business Analyst", location_text="Bengaluru", country="India")
    sm.upsert_record(st, f1, NOW)
    e = st["jobs"]["acme::SR-1"]
    assert e["state"] == "notification_pending"
    sm.mark_sent(e)
    fp1 = e["fingerprint"]

    # Flip to F2 (excluded_non_india)
    f2 = mk(requisition_id="SR-1", cls=ng.CLS_EXCL_NON_INDIA, title="Business Analyst",
            location_text="Amsterdam", country="Netherlands")
    act2 = sm.upsert_record(st, f2, NOW + timedelta(hours=1))
    assert act2 == "updated" and fp1 in e["alerted_fingerprints"]

    # Flip back to F1 -> must be blocked as duplicate, never notification_pending
    act3 = sm.upsert_record(st, f1, NOW + timedelta(hours=2))
    assert act3 == "duplicate"
    assert e["state"] == "alert_sent" and e["notification_payload"] is None
    assert sm.due_entries(st, NOW + timedelta(hours=2)) == []

    # Also verify end-to-end through run_pilot.run (F1 -> F2 -> F1 sends only once)
    sent = []
    send = lambda t: sent.append(t) or (True, "ok")
    p_seen, p_health = str(tmp_path / "seen.json"), str(tmp_path / "health.json")
    j_f1 = dict(FX["jobs"]["fresh_india"])
    j_f2 = dict(FX["jobs"]["fresh_india"], location_text="Amsterdam", country="Netherlands")
    run_pilot.run([FX["employer"]], RULES, p_seen, p_health, NOW,
                  collectors={"workday": lambda emp, **kw: {"jobs": [j_f1], "errors": [], "status": "OK"}},
                  verify=lambda u, a: (ng.LINK_VERIFIED, "ok"), send=send)
    assert len(sent) == 1
    run_pilot.run([FX["employer"]], RULES, p_seen, p_health, NOW + timedelta(hours=1),
                  collectors={"workday": lambda emp, **kw: {"jobs": [j_f2], "errors": [], "status": "OK"}},
                  verify=lambda u, a: (ng.LINK_VERIFIED, "ok"), send=send)
    assert len(sent) == 1
    _, _, s3 = run_pilot.run([FX["employer"]], RULES, p_seen, p_health, NOW + timedelta(hours=2),
                             collectors={"workday": lambda emp, **kw: {"jobs": [j_f1], "errors": [], "status": "OK"}},
                             verify=lambda u, a: (ng.LINK_VERIFIED, "ok"), send=send)
    assert len(sent) == 1 and s3["sent"] == 0 and s3["duplicate"] == 1


@pytest.mark.parametrize("raw_date,expected_cls", [
    ("Posted 30+ Days Ago", ng.CLS_EXCL_STALE),
    ("Posted 22 Days Ago", ng.CLS_EXCL_STALE),
    ("Posted 45+ Days Ago", ng.CLS_EXCL_STALE),
    ("Posted 3 Days Ago", ng.CLS_REVIEW),
])
def test_relative_posted_on_stale_routing(raw_date, expected_cls):
    raw = dict(FX["jobs"]["fresh_india"], posted_date_raw=raw_date)
    r = ng.classify(ng.normalize_job(raw, FX["employer"], RULES, NOW), RULES, NOW)
    assert r["classification"] == expected_cls


def test_workday_falls_back_to_list_posted_on_when_start_date_absent():
    def h(method, url, kw, n):
        if method == "POST":
            return Resp(200, {"total": 1, "jobPostings": [
                {"title": "Business Analyst", "externalPath": "/job/B/BA_30",
                 "locationsText": "Bengaluru", "postedOn": "Posted 30+ Days Ago", "bulletFields": ["R30"]}]})
        return Resp(200, {"jobPostingInfo": {"jobReqId": "R30", "country": {"descriptor": "India"},
                                             "location": "Bengaluru"}})  # no startDate
    emp = dict(EMPS["accenture"], search_terms=["analyst"], max_pages=1)
    res = enterprise_portal.collect(emp, session=Session(h), sleep=NOSLEEP)
    assert len(res["jobs"]) == 1 and res["jobs"][0]["posted_date_raw"] == "Posted 30+ Days Ago"
    r = ng.classify(ng.normalize_job(res["jobs"][0], emp, RULES, NOW), RULES, NOW)
    assert r["classification"] == ng.CLS_EXCL_STALE


@pytest.mark.parametrize("city", ["Amsterdam", "Dublin", "Frankfurt", "Zurich", "Tokyo", "Sydney", "Toronto", "London", "Dubai"])
def test_standalone_foreign_hubs_excluded_non_india(city):
    assert ng.gate_location(city, None, RULES) == "non_india"
    raw = dict(FX["jobs"]["fresh_india"], location_text=city, country=None)
    r = ng.classify(ng.normalize_job(raw, FX["employer"], RULES, NOW), RULES, NOW)
    assert r["classification"] == ng.CLS_EXCL_NON_INDIA


def test_workday_polite_pacing_between_requests():
    sleeps = []
    emp = dict(EMPS["genpact"], max_pages=1, max_detail_fetches=2)
    enterprise_portal.collect(emp, session=Session(workday_handler(2)), sleep=sleeps.append)
    # 1 list POST + 2 detail GETs = 2 inter-request pacing sleeps
    assert len(sleeps) == 2
    assert all(0.8 <= s <= 1.5 for s in sleeps)
