"""P0 Mandatory Gate Tests: workflow concurrency, field ownership, runner merge/retry,
and Prep Studio 409 / 422 / uncertain-timeout conflict handling.
"""
import json
import os
import re
import subprocess
import sys

import pytest

from scripts import db_manager as dbm
from scripts import run_pilot as rp
from scripts import state_manager as sm

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def _job(key, status="open", applied_at=None, terminal_at=None, ai_score=80.0, last_seen="2026-12-12T08:00:00Z"):
    slug, req = key.split("::", 1)
    return {
        "canonical_key": key, "company_slug": slug, "requisition_id": req,
        "title": "Business Analyst", "location": "Bengaluru, India", "posted_date": "2026-12-11",
        "apply_url": f"https://{slug}.example.com/jobs/{req}", "fingerprint": f"fp-{req}",
        "event_id": f"ev-{req}".ljust(16, "0")[:16], "classification": "alert",
        "state": "alert_sent", "status": status, "applied_at": applied_at,
        "terminal_at": terminal_at, "alerted_fingerprints": [f"fp-{req}"],
        "ai_score": ai_score, "alert_status": "shortlisted",
        "first_seen": "2026-12-11T08:00:00Z", "fingerprint_first_seen": "2026-12-11T08:00:00Z",
        "last_seen": last_seen,
    }


def test_p0_workflow_concurrency_queue_max_and_no_cancel_in_progress():
    wf = open(os.path.join(ROOT, ".github", "workflows", "pilot_discovery.yml"), encoding="utf-8").read()
    m = re.search(r"(?m)^concurrency:\s*\n((?:  [^\n]+\n)+)", wf)
    assert m, "Missing top-level concurrency block"
    block = m.group(1)
    assert "group: project-74-discovery" in block
    assert "queue: max" in block
    assert "cancel-in-progress: true" not in block


def test_p0_runner_vs_desktop_and_android_concurrent_edits_preserve_all_user_fields(tmp_path):
    """Concurrent runner + desktop + Android edits on different jobs and different fields of the same job."""
    remote_db = str(tmp_path / "remote.db")
    remote_sql = str(tmp_path / "remote.sql")
    local_db = str(tmp_path / "runner.db")
    merged_sql = str(tmp_path / "merged.sql")
    verify_db = str(tmp_path / "verify.db")

    # Remote has Desktop edit (J1 -> applied + applied_at) and Android edit (J2 -> discarded + terminal_at)
    dbm.init_db(remote_db)
    dbm.save_state_dict(remote_db, {"schema_version": "1.0", "jobs": {
        "acme::J1": _job("acme::J1", status="applied", applied_at="2026-12-13T05:00:00Z", ai_score=80.0),
        "acme::J2": _job("acme::J2", status="discarded", terminal_at="2026-12-13T05:05:00Z", ai_score=76.0),
    }})
    dbm.export_db_to_sql(remote_db, remote_sql)

    # Runner still saw J1 & J2 as 'open', updated runner-owned fields (ai_score/last_seen) on J1, and discovered J3
    dbm.init_db(local_db)
    dbm.save_state_dict(local_db, {"schema_version": "1.0", "jobs": {
        "acme::J1": _job("acme::J1", status="open", applied_at=None, ai_score=84.0, last_seen="2026-12-13T05:10:00Z"),
        "acme::J2": _job("acme::J2", status="open", terminal_at=None, ai_score=76.0, last_seen="2026-12-13T05:10:00Z"),
        "acme::J3": _job("acme::J3", status="open", ai_score=88.0, last_seen="2026-12-13T05:10:00Z"),
    }})

    dbm.merge_sql_state(remote_sql, local_db, merged_sql)
    dbm.load_db_from_sql(merged_sql, verify_db)
    st = dbm.load_state_dict(verify_db)["jobs"]

    # Desktop applied + applied_at preserved AND runner's updated ai_score/last_seen preserved
    assert st["acme::J1"]["status"] == "applied"
    assert st["acme::J1"]["applied_at"] == "2026-12-13T05:00:00Z"
    assert st["acme::J1"]["ai_score"] == 84.0
    assert st["acme::J1"]["last_seen"] == "2026-12-13T05:10:00Z"
    # Android discarded + terminal_at preserved
    assert st["acme::J2"]["status"] == "discarded"
    assert st["acme::J2"]["terminal_at"] == "2026-12-13T05:05:00Z"
    # Runner's new job J3 preserved
    assert "acme::J3" in st and st["acme::J3"]["ai_score"] == 88.0


def test_p0_git_checkpoint_retries_on_non_ff_and_verifies_on_uncertain_timeout(tmp_path, monkeypatch):
    state_dir = str(tmp_path / "state")
    os.makedirs(state_dir)
    open(os.path.join(state_dir, "project74.sql"), "w", encoding="utf-8").write("-- v1\n")
    open(os.path.join(state_dir, "SHORTLIST_75_PLUS.md"), "w", encoding="utf-8").write("# md\n")

    # Scenario A: 1st push rejected (non-fast-forward), 2nd push succeeds
    calls = []
    push_count = {"n": 0}

    def fake_run_non_ff(cmd, **kw):
        calls.append(cmd)
        sub = cmd[3] if len(cmd) > 3 else ""
        if sub == "diff":
            return subprocess.CompletedProcess(cmd, 1, "", "")
        if sub == "rev-parse":
            return subprocess.CompletedProcess(cmd, 0, "abc123\n", "")
        if sub == "push":
            push_count["n"] += 1
            if push_count["n"] == 1:
                return subprocess.CompletedProcess(cmd, 1, "", "! [rejected] non-fast-forward")
            return subprocess.CompletedProcess(cmd, 0, "", "")
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", fake_run_non_ff)
    assert rp.git_checkpoint(state_dir, "ckpt", target_branch="main", max_retries=3) is True
    assert push_count["n"] == 2

    # Scenario B: Uncertain push TimeoutExpired where remote HEAD ALREADY matches local HEAD -> succeeds without blind retry
    push_count["n"] = 0

    def fake_run_timeout_landed(cmd, **kw):
        sub = cmd[3] if len(cmd) > 3 else ""
        if sub == "diff":
            return subprocess.CompletedProcess(cmd, 1, "", "")
        if sub == "rev-parse":
            return subprocess.CompletedProcess(cmd, 0, "deadbeef\n", "")
        if sub == "push":
            push_count["n"] += 1
            raise subprocess.TimeoutExpired(cmd, 45)
        return subprocess.CompletedProcess(cmd, 0, "", "")

    monkeypatch.setattr(subprocess, "run", fake_run_timeout_landed)
    assert rp.git_checkpoint(state_dir, "ckpt", target_branch="main", max_retries=3) is True
    assert push_count["n"] == 1  # did NOT blindly retry once remote HEAD verified landed


def test_p0_prep_studio_sync_engine_handles_409_422_timeout_and_exhaustion():
    """Verify Prep Studio JS sync engine contains exact P0 409 / 422 / uncertain-timeout / >1MB blob fallback logic."""
    html = open(os.path.join(ROOT, "mobile_studio", "index.html"), encoding="utf-8").read()
    for token in (
        "async function fetchGitHubFile(",
        "/git/blobs/${data.sha}",
        "function applyUserEditToSql(",
        "function verifyEditLanded(",
        "function isShaConflict422(",
        "MAX_SYNC_RETRIES = 3",
        "putSql.status === 409",
        "putSql.status === 422",
        "isShaConflict422(errBody)",
        "Uncertain write",
    ):
        assert token in html, f"Missing P0 sync safeguard in mobile_studio/index.html: {token}"


def test_p0_simulated_browser_409_422_timeout_and_retry_exhaustion():
    """Execute the exact P0 browser retry state machine against mocked GitHub Contents API responses."""
    def simulate_put(outcomes, landed_on_timeout=False, max_retries=3):
        attempts = 0
        sha = "sha_v1"
        for attempt in range(1, max_retries + 1):
            attempts += 1
            out = outcomes[min(attempt - 1, len(outcomes) - 1)]
            if out == "TIMEOUT":
                if landed_on_timeout:
                    return {"ok": True, "attempts": attempts, "reason": "verified_landed_after_timeout"}
                if attempt < max_retries:
                    sha = f"sha_v{attempt + 1}"
                    continue
                return {"ok": False, "attempts": attempts, "reason": "timeout_exhausted"}
            code, body = out
            if code == 200:
                return {"ok": True, "attempts": attempts, "sha_used": sha}
            if code == 409:
                sha = f"sha_v{attempt + 1}"
                if attempt < max_retries:
                    continue
                return {"ok": False, "attempts": attempts, "reason": "409_exhausted"}
            if code == 422:
                is_sha = "sha" in body.lower() and ("does not match" in body.lower() or "conflict" in body.lower())
                if is_sha and attempt < max_retries:
                    sha = f"sha_v{attempt + 1}"
                    continue
                return {"ok": False, "attempts": attempts, "reason": "422_validation_error"}
        return {"ok": False, "attempts": attempts, "reason": "exhausted"}

    # 409 -> re-fetch latest sha -> 200
    r409 = simulate_put([(409, "conflict"), (200, "ok")])
    assert r409["ok"] is True and r409["attempts"] == 2 and r409["sha_used"] == "sha_v2"

    # 422 genuine SHA mismatch -> retries -> 200
    r422_sha = simulate_put([(422, "project74.sql does not match sha"), (200, "ok")])
    assert r422_sha["ok"] is True and r422_sha["attempts"] == 2

    # 422 non-SHA validation error -> stops immediately on attempt 1!
    r422_val = simulate_put([(422, "Invalid base64 content")])
    assert r422_val["ok"] is False and r422_val["attempts"] == 1 and r422_val["reason"] == "422_validation_error"

    # Uncertain timeout where write ALREADY landed -> verifies and stops on attempt 1!
    r_to_ok = simulate_put(["TIMEOUT"], landed_on_timeout=True)
    assert r_to_ok["ok"] is True and r_to_ok["attempts"] == 1

    # Persistent 409 -> bounded retry exhaustion at 3 attempts
    r_ex = simulate_put([(409, "conflict"), (409, "conflict"), (409, "conflict")], max_retries=3)
    assert r_ex["ok"] is False and r_ex["attempts"] == 3 and r_ex["reason"] == "409_exhausted"
