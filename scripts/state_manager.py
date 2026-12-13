"""Two-phase state management for Stage A.

State file: {"schema_version","jobs":{canonical_key: entry}}
Entry states (monotonic rank, same fingerprint only):
  discovered < notification_pending < dlq_retryable < alert_sent
"""
import copy
import json
import os
import shutil
from datetime import datetime, timedelta, timezone

from scripts.normalize_and_gate import is_excluded, CLS_CLOSED, CLS_ALERT, CLS_REVIEW

SCHEMA_VERSION = "1.0"
RANK = {"discovered": 0, "notification_pending": 1, "dlq_retryable": 2, "alert_sent": 3}
PRUNE_DAYS = 60
DLQ_BASE_HOURS = 6
DLQ_CAP_HOURS = 24
MAX_SEND_ATTEMPTS = 3
MAX_REPLAY_BATCH = 5


class CheckpointError(Exception):
    pass


def iso(dt):
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def parse_iso(s):
    return datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)


def empty_state():
    return {"schema_version": SCHEMA_VERSION, "jobs": {}}


# ------------------------------------------------------------------ persistence
def save_state(path, state):
    """Atomic write; keeps previous good copy as .bak."""
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    if os.path.exists(path):
        shutil.copyfile(path, path + ".bak")
    tmp = path + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(state, f, sort_keys=True, indent=1, ensure_ascii=False)
    os.replace(tmp, path)


def _valid(state):
    return isinstance(state, dict) and isinstance(state.get("jobs"), dict)


def load_state(path):
    """Returns (state, recovery) where recovery is None | 'backup' | 'empty'. Corrupt files are quarantined."""
    if not os.path.exists(path):
        return empty_state(), None
    try:
        with open(path, encoding="utf-8") as f:
            st = json.load(f)
        if _valid(st):
            return st, None
    except (ValueError, OSError):
        pass
    try:
        os.replace(path, path + ".corrupt.json")
    except OSError:
        pass
    bak = path + ".bak"
    if os.path.exists(bak):
        try:
            with open(bak, encoding="utf-8") as f:
                st = json.load(f)
            if _valid(st):
                return st, "backup"
        except (ValueError, OSError):
            pass
    return empty_state(), "empty"


# ------------------------------------------------------------------ gate 1: dedup / supersede
def _new_entry(rec, now):
    return {
        "canonical_key": rec["canonical_key"],
        "fingerprint": rec["fingerprint"],
        "event_id": rec["event_id"],
        "state": "discovered",
        "classification": rec["classification"],
        "status": rec["status"],
        "first_seen": iso(now),
        "fingerprint_first_seen": iso(now),
        "last_seen": iso(now),
        "terminal_at": None,
        "notification_payload": None,
        "failed_attempts": 0,
        "dlq_retry_count": 0,
        "next_retry_at": None,
        "alerted_fingerprints": [],
    }


def _is_terminal(classification, status):
    return is_excluded(classification) or classification == CLS_CLOSED or status == "closed"


def make_payload(rec):
    """Minimal, non-personal notification payload (committed at Checkpoint 1)."""
    p = {
        "event_id": rec["event_id"],
        "canonical_key": rec["canonical_key"],
        "company_name": rec["company_name"],
        "title": rec["title"],
        "requisition_id": rec.get("requisition_id"),
        "location": rec["structured_location"]["text"],
        "apply_url": rec["canonical_apply_url"],
        "verified_careers_url": rec.get("verified_careers_url"),
        "link_status": rec.get("link_status"),
        "classification": rec["classification"],
        "reasons": rec.get("reasons", []),
        "source_posted_date": rec.get("source_posted_date"),
    }
    if rec.get("ai_score") is not None:
        p["ai_score"] = rec["ai_score"]
        p["matched_skills"] = rec.get("matched_skills") or []
        p["skill_gaps"] = rec.get("skill_gaps") or []
        if rec.get("rationale"):
            p["rationale"] = rec["rationale"]
        if rec.get("role_one_liner"):
            p["role_one_liner"] = rec["role_one_liner"]
    if rec.get("company_intel_line"):
        p["company_intel_line"] = rec["company_intel_line"]
    return p


def reclassify_unsent(entry, rec, now):
    """Rules changed for an unchanged fingerprint: re-evaluate entries whose alert was NOT sent yet.
    Never touches alert_sent entries (no re-alerting)."""
    if entry["state"] == "alert_sent" or entry["classification"] == rec["classification"]:
        return False
    entry["classification"] = rec["classification"]
    if is_excluded(rec["classification"]) or rec["classification"] == CLS_CLOSED:
        entry.update(state="discovered", notification_payload=None, failed_attempts=0,
                     dlq_retry_count=0, next_retry_at=None)
        if not entry.get("terminal_at"):
            entry["terminal_at"] = iso(now)
    elif entry.get("notification_payload"):
        entry["notification_payload"]["classification"] = rec["classification"]
        entry["notification_payload"]["reasons"] = rec.get("reasons", [])
    return True


def upsert_record(state, rec, now):
    """Returns action: new | duplicate | updated | superseded_pending."""
    jobs = state["jobs"]
    key = rec["canonical_key"]
    e = jobs.get(key)
    if e is None:
        e = _new_entry(rec, now)
        jobs[key] = e
        action = "new"
    elif e["fingerprint"] == rec["fingerprint"]:
        e["last_seen"] = iso(now)
        e["classification"] = rec["classification"]
        if rec["status"] == "open" and e.get("terminal_at") and not _is_terminal(rec["classification"], rec["status"]):
            e["terminal_at"] = None
        return "duplicate"
    else:
        was_pending = e["state"] in ("notification_pending", "dlq_retryable")
        prev = e["fingerprint"]
        if e["state"] == "alert_sent" and prev not in e["alerted_fingerprints"]:
            e["alerted_fingerprints"].append(prev)
        if rec["fingerprint"] in e.get("alerted_fingerprints", []):
            e.update({
                "fingerprint": rec["fingerprint"], "event_id": rec["event_id"], "state": "alert_sent",
                "classification": rec["classification"], "status": rec["status"],
                "last_seen": iso(now), "terminal_at": None,
                "notification_payload": None, "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
            })
            return "duplicate"
        e.update({
            "fingerprint": rec["fingerprint"], "event_id": rec["event_id"], "state": "discovered",
            "classification": rec["classification"], "status": rec["status"],
            "fingerprint_first_seen": iso(now), "last_seen": iso(now),
            "notification_payload": None, "failed_attempts": 0, "dlq_retry_count": 0, "next_retry_at": None,
        })
        # reopen / material change clears terminal_at (re-set below if still terminal)
        e["terminal_at"] = None
        action = "superseded_pending" if was_pending else "updated"
    if _is_terminal(rec["classification"], rec["status"]):
        if not e.get("terminal_at"):
            e["terminal_at"] = iso(now)
    else:
        e["terminal_at"] = None
        if (rec["classification"] in (CLS_ALERT, CLS_REVIEW)
                and e["state"] == "discovered"
                and rec["fingerprint"] not in e.get("alerted_fingerprints", [])):
            e["state"] = "notification_pending"
            e["notification_payload"] = make_payload(rec)
    return action


# ------------------------------------------------------------------ merge (monotonic per fingerprint)
def merge_entries(a, b):
    if a["fingerprint"] == b["fingerprint"]:
        win, lose = (a, b) if RANK[a["state"]] >= RANK[b["state"]] else (b, a)
        out = copy.deepcopy(win)
        if lose["state"] == win["state"]:
            out["dlq_retry_count"] = max(a.get("dlq_retry_count", 0), b.get("dlq_retry_count", 0))
        out["first_seen"] = min(a["first_seen"], b["first_seen"])
        out["last_seen"] = max(a["last_seen"], b["last_seen"])
        out["alerted_fingerprints"] = sorted(set(a.get("alerted_fingerprints", [])) | set(b.get("alerted_fingerprints", [])))
        if out["state"] == "alert_sent":
            out["notification_payload"] = None
        return out
    # different fingerprints: the more recent fingerprint wins (F3 supersedes F2); never regress across fingerprints
    newer = a if a["fingerprint_first_seen"] >= b["fingerprint_first_seen"] else b
    older = b if newer is a else a
    out = copy.deepcopy(newer)
    out["alerted_fingerprints"] = sorted(set(newer.get("alerted_fingerprints", [])) | set(older.get("alerted_fingerprints", []))
                                         | ({older["fingerprint"]} if older["state"] == "alert_sent" else set()))
    return out


def merge_states(a, b):
    out = empty_state()
    for key in set(a["jobs"]) | set(b["jobs"]):
        if key in a["jobs"] and key in b["jobs"]:
            out["jobs"][key] = merge_entries(a["jobs"][key], b["jobs"][key])
        else:
            out["jobs"][key] = copy.deepcopy(a["jobs"].get(key) or b["jobs"][key])
    return out


# ------------------------------------------------------------------ sending lifecycle
def mark_sent(entry):
    entry["state"] = "alert_sent"
    entry["notification_payload"] = None
    entry["failed_attempts"] = 0
    entry["next_retry_at"] = None


def dlq_backoff(retry_count, now):
    hours = min(DLQ_BASE_HOURS * (2 ** (retry_count - 1)), DLQ_CAP_HOURS)
    return now + timedelta(hours=hours)


def mark_failed(entry, now, attempts=MAX_SEND_ATTEMPTS):
    """Called after a full round of failed attempts => DLQ with exponential backoff."""
    entry["failed_attempts"] = entry.get("failed_attempts", 0) + attempts
    entry["state"] = "dlq_retryable"
    entry["dlq_retry_count"] = entry.get("dlq_retry_count", 0) + 1
    entry["next_retry_at"] = iso(dlq_backoff(entry["dlq_retry_count"], now))


def due_entries(state, now, replay_key=None, replay_batch=0):
    """Pending entries plus DLQ entries whose backoff has elapsed; bounded manual replay ignores backoff."""
    due, seen = [], set()
    for k, e in sorted(state["jobs"].items()):
        if e["state"] == "notification_pending" and e.get("notification_payload"):
            due.append(k); seen.add(k)
        elif e["state"] == "dlq_retryable" and e.get("notification_payload"):
            if e.get("next_retry_at") and parse_iso(e["next_retry_at"]) <= now:
                due.append(k); seen.add(k)
    replay = []
    if replay_key and replay_key in state["jobs"] and state["jobs"][replay_key]["state"] == "dlq_retryable":
        replay.append(replay_key)
    cap = min(max(int(replay_batch or 0), 0), MAX_REPLAY_BATCH)
    if replay_key:
        cap = max(cap, 1)
    for k, e in sorted(state["jobs"].items()):
        if len(replay) >= cap:
            break
        if e["state"] == "dlq_retryable" and k not in replay and e.get("notification_payload"):
            replay.append(k)
    replay = replay[:cap]
    for k in replay:
        if k not in seen:
            due.append(k); seen.add(k)
    return due


# ------------------------------------------------------------------ pruning
def prune(state, now):
    removed = []
    cutoff = now - timedelta(days=PRUNE_DAYS)
    for k, e in list(state["jobs"].items()):
        t = e.get("terminal_at")
        if t and _is_terminal(e.get("classification", ""), e.get("status", "")) and parse_iso(t) <= cutoff:
            del state["jobs"][k]
            removed.append(k)
    return removed
