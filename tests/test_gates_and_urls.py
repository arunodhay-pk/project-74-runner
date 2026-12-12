import hashlib
import json
import os
from datetime import datetime, timezone

import pytest

from scripts import normalize_and_gate as ng
from scripts import telegram_notifier as tn

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
NOW = datetime(2026, 12, 8, 12, 0, tzinfo=timezone.utc)


@pytest.fixture(scope="session")
def rules():
    with open(os.path.join(ROOT, "config", "filter_rules.json"), encoding="utf-8") as f:
        return json.load(f)


@pytest.fixture(scope="session")
def fx():
    with open(os.path.join(ROOT, "tests", "fixtures", "edge_case_jobs.json"), encoding="utf-8") as f:
        return json.load(f)


def rec_for(fx, rules, name, **over):
    raw = dict(fx["jobs"][name])
    raw.update(over)
    return ng.classify(ng.normalize_job(raw, fx["employer"], rules, NOW), rules, NOW)


# ------------------------------------------------------------------ URLs / keys
def test_url_path_case_preserved_and_tracking_stripped(fx, rules):
    r = rec_for(fx, rules, "fresh_india")
    assert r["canonical_apply_url"] == "https://jobs.acme.example/Careers/Job/Chennai/BA_R-100?id=7"


def test_url_only_scheme_and_host_lowercased(rules):
    u = ng.canonical_url("HTTPS://HOST.Example.com/Path/CaSe?Keep=Yes&utm_campaign=a&gh_src=b#x", rules)
    assert u == "https://host.example.com/Path/CaSe?Keep=Yes"


def test_identity_key_req_id_and_fallback(fx, rules):
    assert rec_for(fx, rules, "fresh_india")["canonical_key"] == "acme::R-100"
    r = rec_for(fx, rules, "no_req_id")
    assert r["canonical_key"] == "acme::https://jobs.acme.example/Careers/Job/AbC_Path"


# ------------------------------------------------------------------ fingerprint / event id
def test_canonical_json_nfc_whitespace_and_order():
    a = {"b": "Caf\u00e9  x", "a": [1, None]}
    b = {"a": [1, None], "b": "Cafe\u0301 x"}
    assert ng.canonical_json(a) == ng.canonical_json(b) == '{"a":[1,null],"b":"Caf\u00e9 x"}'


def test_fingerprint_is_sha256_of_canonical_json(fx, rules):
    r = rec_for(fx, rules, "fresh_india")
    keys = ("canonical_apply_url", "title", "structured_location", "work_mode",
            "work_auth_evidence", "source_posted_date", "status", "jd_sha256")
    expected = hashlib.sha256(ng.canonical_json({k: r[k] for k in keys}).encode("utf-8")).hexdigest()
    assert r["fingerprint"] == expected
    assert r["schema_version"] == "1.0"


def test_fingerprint_changes_on_material_change_only(fx, rules):
    a = rec_for(fx, rules, "fresh_india")
    same = rec_for(fx, rules, "fresh_india", title="Business   Analyst")
    changed = rec_for(fx, rules, "fresh_india", title="Business Analyst II")
    assert a["fingerprint"] == same["fingerprint"]
    assert a["fingerprint"] != changed["fingerprint"]


def test_event_id_16_hex(fx, rules):
    r = rec_for(fx, rules, "fresh_india")
    exp = hashlib.sha256(f"{r['canonical_key']}:{r['fingerprint']}".encode()).hexdigest()[:16]
    assert r["event_id"] == exp and len(exp) == 16
    int(exp, 16)


# ------------------------------------------------------------------ date routing
def test_fresh_confirmed_posted_date_is_alert(fx, rules):
    assert rec_for(fx, rules, "fresh_india")["classification"] == ng.CLS_ALERT


@pytest.mark.parametrize("name,status", [("missing_date", "missing"), ("future_date", "future"),
                                         ("invalid_date", "invalid")])
def test_bad_dates_route_to_review(fx, rules, name, status):
    r = rec_for(fx, rules, name)
    assert r["date_status"] == status
    assert r["classification"] == ng.CLS_REVIEW


def test_stale_confirmed_date_excluded(fx, rules):
    assert rec_for(fx, rules, "stale")["classification"] == ng.CLS_EXCL_STALE


def test_updated_date_type_never_stale_or_confirmed(fx, rules):
    emp = dict(fx["employer"], date_field_type="updated_date")
    raw = dict(fx["jobs"]["stale"])
    r = ng.classify(ng.normalize_job(raw, emp, rules, NOW), rules, NOW)
    assert r["classification"] == ng.CLS_REVIEW and r["source_posted_date"] is None


# ------------------------------------------------------------------ role / location / work-auth
def test_role_gate(fx, rules):
    assert rec_for(fx, rules, "irrelevant_role")["classification"] == ng.CLS_EXCL_ROLE


def test_location_and_work_auth_are_separate(fx, rules):
    r = rec_for(fx, rules, "us_workauth_india")
    assert r["location_gate"] == "india"             # location stays India
    assert r["classification"] == ng.CLS_REVIEW       # work-auth conflict only forces review
    assert any("work-auth" in x for x in r["reasons"])
    assert r["work_auth_evidence"]


def test_non_india_excluded(fx, rules):
    assert rec_for(fx, rules, "non_india")["classification"] == ng.CLS_EXCL_NON_INDIA


def test_ambiguous_city_needs_country_context(fx, rules):
    r = rec_for(fx, rules, "ambiguous_city")
    assert r["location_gate"] == "unknown" and r["classification"] == ng.CLS_REVIEW
    r2 = rec_for(fx, rules, "ambiguous_city", country="India")
    assert r2["location_gate"] == "india" and r2["classification"] == ng.CLS_ALERT


# ------------------------------------------------------------------ link gate
ALLOW = ["jobs.acme.example"]
GOOD_IP = lambda host: ["93.184.216.34"]


def fetcher(script):
    calls = []

    def f(url, ip, host):
        calls.append((url, ip, host))
        return script[min(len(calls) - 1, len(script) - 1)]
    f.calls = calls
    return f


def test_link_verified(rules):
    f = fetcher([(200, {}, "<html>Business Analyst apply</html>")])
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, GOOD_IP)[0] == ng.LINK_VERIFIED
    assert f.calls[0][1] == "93.184.216.34"  # connection pinned to validated IP


def test_link_http_scheme_unsafe(rules):
    assert ng.verify_link("http://jobs.acme.example/x", ALLOW, rules, fetcher([(200, {}, "")]), GOOD_IP)[0] == ng.LINK_UNSAFE


def test_link_off_allowlist_unsafe(rules):
    assert ng.verify_link("https://evil.example/x", ALLOW, rules, fetcher([(200, {}, "")]), GOOD_IP)[0] == ng.LINK_UNSAFE


@pytest.mark.parametrize("ip", ["127.0.0.1", "10.1.2.3", "192.168.0.5", "169.254.169.254", "0.0.0.0", "::1", "240.0.0.1"])
def test_link_blocked_ips(rules, ip):
    f = fetcher([(200, {}, "")])
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, lambda h: [ip])[0] == ng.LINK_UNSAFE
    assert not f.calls


def test_link_hop_redirect_to_offlist_host_unsafe(rules):
    f = fetcher([(302, {"Location": "https://evil.example/steal"}, "")])
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, GOOD_IP)[0] == ng.LINK_UNSAFE
    assert len(f.calls) == 1  # never fetched the evil host


def test_link_hop_redirect_to_private_ip_unsafe(rules):
    f = fetcher([(302, {"Location": "https://jobs.acme.example/y"}, "")])
    ips = iter([["93.184.216.34"], ["10.0.0.1"]])
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, lambda h: next(ips))[0] == ng.LINK_UNSAFE


def test_link_redirect_to_http_unsafe(rules):
    f = fetcher([(301, {"location": "http://jobs.acme.example/y"}, "")])
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, GOOD_IP)[0] == ng.LINK_UNSAFE


def test_link_max_five_hops(rules):
    f = fetcher([(302, {"Location": "/next"}, "")])
    status, detail = ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, GOOD_IP)
    assert status == ng.LINK_UNVERIFIED and len(f.calls) == 6  # initial + 5 redirects, then stop


def test_link_soft_404_and_404_and_error(rules):
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules,
                          fetcher([(200, {}, "Sorry, this job is no longer available")]), GOOD_IP)[0] == ng.LINK_UNVERIFIED
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, fetcher([(404, {}, "")]), GOOD_IP)[0] == ng.LINK_UNVERIFIED

    def boom(*a):
        raise TimeoutError()
    assert ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, boom, GOOD_IP)[0] == ng.LINK_UNVERIFIED


def test_link_unverified_downgrades_alert_to_review(fx, rules):
    r = rec_for(fx, rules, "fresh_india")
    ng.apply_link_result(r, ng.LINK_UNVERIFIED)
    assert r["classification"] == ng.CLS_REVIEW
    r2 = rec_for(fx, rules, "fresh_india")
    ng.apply_link_result(r2, ng.LINK_VERIFIED)
    assert r2["classification"] == ng.CLS_ALERT


# ------------------------------------------------------------------ telegram formatting
def payload(fx, rules, name="fresh_india", link=ng.LINK_VERIFIED, **over):
    from scripts.state_manager import make_payload
    r = rec_for(fx, rules, name)
    ng.apply_link_result(r, link)
    p = make_payload(r)
    p.update(over)
    return p


def test_link_unsafe_url_omitted_and_careers_url_shown(fx, rules):
    p = payload(fx, rules, link=ng.LINK_UNSAFE)
    msg = tn.format_message(p, "2026-12-08T00:00:00Z")
    assert p["apply_url"].split("?")[0] not in msg
    assert "Jobs.Acme" not in msg and "BA_R-100" not in msg
    assert "https://jobs.acme.example/Careers" in msg
    assert "[REVIEW NEEDED]" in msg


def test_message_fields_and_escaping(fx, rules):
    p = payload(fx, rules, title="<script>alert(1)</script> & co")
    msg = tn.format_message(p, "2026-12-08T00:00:00Z")
    assert "<script>" not in msg and "&lt;script&gt;" in msg
    assert p["event_id"] in msg and len(p["event_id"]) == 16
    assert "Req ID: R-100" in msg and "First Seen: 2026-12-08T00:00:00Z" in msg


def test_req_id_fallback_is_8char_key_hash(fx, rules):
    p = payload(fx, rules, name="no_req_id")
    msg = tn.format_message(p, "t")
    h = hashlib.sha256(p["canonical_key"].encode()).hexdigest()[:8]
    assert f"Req ID: {h}" in msg


def test_length_validated_after_escaping(fx, rules):
    nasty = "<&>" * 5000   # expands 4x when escaped
    p = payload(fx, rules, title=nasty, company_name=nasty, location=nasty,
                reasons=[nasty], verified_careers_url="https://x/" + "&" * 5000)
    msg = tn.format_message(p, "t")
    assert len(msg) <= 3800
    assert "&amp;lt;" not in msg  # not double-escaped


def test_detail_verified_skips_html_get_but_enforces_ssrf_and_allowlist(rules):
    f = fetcher([(500, {}, "should not be called")])
    status, detail = ng.verify_link("https://jobs.acme.example/job/1", ALLOW, rules, f, GOOD_IP, detail_verified=True)
    assert (status, detail) == (ng.LINK_VERIFIED, "detail_api_verified")
    assert not f.calls

    # Still blocks non-https, off-allowlist host, and private/loopback IPs
    assert ng.verify_link("http://jobs.acme.example/job/1", ALLOW, rules, f, GOOD_IP, detail_verified=True)[0] == ng.LINK_UNSAFE
    assert ng.verify_link("https://evil.example/job/1", ALLOW, rules, f, GOOD_IP, detail_verified=True)[0] == ng.LINK_UNSAFE
    assert ng.verify_link("https://jobs.acme.example/job/1", ALLOW, rules, f, lambda h: ["127.0.0.1"], detail_verified=True)[0] == ng.LINK_UNSAFE
    assert not f.calls


def test_verify_link_retries_once_on_429_and_timeout(rules):
    sleeps = []
    f = fetcher([(429, {}, ""), (200, {}, "<html>ok</html>")])
    status, detail = ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, f, GOOD_IP, sleep=sleeps.append)
    assert (status, detail) == (ng.LINK_VERIFIED, "ok") and sleeps == [3] and len(f.calls) == 2

    sleeps2 = []
    attempts = {"n": 0}

    def flaky(*a):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise TimeoutError()
        return (200, {}, "<html>ok</html>")

    status2, detail2 = ng.verify_link("https://jobs.acme.example/x", ALLOW, rules, flaky, GOOD_IP, sleep=sleeps2.append)
    assert (status2, detail2) == (ng.LINK_VERIFIED, "ok") and sleeps2 == [3] and attempts["n"] == 2


def test_apply_link_result_includes_diagnostic_detail(fx, rules):
    r = rec_for(fx, rules, "fresh_india")
    ng.apply_link_result(r, ng.LINK_UNVERIFIED, "http 429")
    assert r["classification"] == ng.CLS_REVIEW
    assert "link LINK_UNVERIFIED (http 429)" in r["reasons"]
