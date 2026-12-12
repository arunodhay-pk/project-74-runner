"""SQLite storage layer backed by a deterministic SQL dump (`project74.sql`).

Zero external dependencies (Python built-in `sqlite3` only).
"""
from contextlib import contextmanager
from datetime import datetime, timezone
import json
import os
import sqlite3
import tempfile

COVERAGE_STATES = (
    "COLLECTOR_WORKING_WITH_JOBS",
    "COLLECTOR_WORKING_NO_JOBS",
    "FALLBACK_COVERED",
    "URL_FOUND",
    "ATS_IDENTIFIED",
    "COLLECTOR_FAILED",
    "UNCOVERED",
    "MANUAL_VERIFICATION_REQUIRED",
)

SCHEMA_SQL = """CREATE TABLE IF NOT EXISTS employers (
    company_slug TEXT PRIMARY KEY,
    company_name TEXT NOT NULL,
    ats_platform TEXT NOT NULL,
    careers_url TEXT,
    connector_config_json TEXT,
    is_active INTEGER NOT NULL DEFAULT 0,
    stage_status TEXT NOT NULL DEFAULT 'staged_for_scoring',
    scan_batch TEXT NOT NULL DEFAULT 'A',
    coverage_status TEXT NOT NULL DEFAULT 'UNCOVERED',
    priority_tier TEXT NOT NULL DEFAULT 'C',
    last_checked_at TEXT,
    last_success_at TEXT,
    jobs_found INTEGER NOT NULL DEFAULT 0,
    last_scanned_at TEXT,
    notes TEXT
);

CREATE TABLE IF NOT EXISTS jobs (
    canonical_key TEXT PRIMARY KEY,
    company_slug TEXT NOT NULL,
    requisition_id TEXT,
    title TEXT,
    location TEXT,
    posted_date TEXT,
    apply_url TEXT,
    fingerprint TEXT NOT NULL,
    event_id TEXT NOT NULL,
    classification TEXT NOT NULL,
    state TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'open',
    alerted_fingerprints_json TEXT NOT NULL DEFAULT '[]',
    ai_score REAL,
    matched_skills_json TEXT,
    skill_gaps_json TEXT,
    alert_status TEXT,
    first_seen TEXT NOT NULL,
    fingerprint_first_seen TEXT NOT NULL,
    last_seen TEXT NOT NULL,
    terminal_at TEXT,
    failed_attempts INTEGER NOT NULL DEFAULT 0,
    dlq_retry_count INTEGER NOT NULL DEFAULT 0,
    next_retry_at TEXT,
    notification_payload_json TEXT,
    applied_at TEXT,
    source_channel TEXT NOT NULL DEFAULT 'channel_b_direct',
    score_tier TEXT
);

CREATE TABLE IF NOT EXISTS scan_health (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL,
    company_slug TEXT NOT NULL,
    status TEXT NOT NULL,
    jobs_seen INTEGER NOT NULL DEFAULT 0,
    error_detail TEXT,
    checked_at TEXT NOT NULL
);
"""

TABLE_COLUMNS = {
    "employers": (
        "company_slug", "company_name", "ats_platform", "careers_url",
        "connector_config_json", "is_active", "stage_status", "scan_batch",
        "coverage_status", "priority_tier", "last_checked_at", "last_success_at", "jobs_found",
        "last_scanned_at", "notes",
    ),
    "jobs": (
        "canonical_key", "company_slug", "requisition_id", "title", "location",
        "posted_date", "apply_url", "fingerprint", "event_id", "classification",
        "state", "status", "alerted_fingerprints_json", "ai_score",
        "matched_skills_json", "skill_gaps_json", "alert_status",
        "first_seen", "fingerprint_first_seen", "last_seen", "terminal_at",
        "failed_attempts", "dlq_retry_count", "next_retry_at", "notification_payload_json",
        "applied_at", "source_channel", "score_tier",
    ),
    "scan_health": (
        "id", "run_id", "company_slug", "status", "jobs_seen", "error_detail", "checked_at",
    ),
}

MAX_HEALTH_ROWS = 200


@contextmanager
def _connect(db_path):
    os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    conn = sqlite3.connect(db_path)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            yield conn
    finally:
        conn.close()


def _ensure_migrations(conn):
    job_cols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
    if "applied_at" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN applied_at TEXT")
    if "source_channel" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN source_channel TEXT NOT NULL DEFAULT 'channel_b_direct'")
    if "score_tier" not in job_cols:
        conn.execute("ALTER TABLE jobs ADD COLUMN score_tier TEXT")

    emp_cols = {r[1] for r in conn.execute("PRAGMA table_info(employers)").fetchall()}
    if "scan_batch" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN scan_batch TEXT NOT NULL DEFAULT 'A'")
    if "coverage_status" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN coverage_status TEXT NOT NULL DEFAULT 'UNCOVERED'")
        conn.execute(
            """UPDATE employers SET coverage_status = CASE
                   WHEN is_active = 1 THEN 'COLLECTOR_WORKING_NO_JOBS'
                   WHEN ats_platform IS NOT NULL AND ats_platform != 'unsupported' THEN 'ATS_IDENTIFIED'
                   WHEN careers_url IS NOT NULL AND TRIM(careers_url) != '' THEN 'URL_FOUND'
                   ELSE 'UNCOVERED'
               END"""
        )
    if "priority_tier" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN priority_tier TEXT NOT NULL DEFAULT 'C'")
        conn.execute(
            """UPDATE employers SET priority_tier = CASE
                   WHEN stage_status = 'active_pilot' THEN 'A'
                   WHEN is_active = 1 THEN 'B'
                   ELSE 'C'
               END"""
        )
    if "last_checked_at" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN last_checked_at TEXT")
    if "last_success_at" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN last_success_at TEXT")
    if "jobs_found" not in emp_cols:
        conn.execute("ALTER TABLE employers ADD COLUMN jobs_found INTEGER NOT NULL DEFAULT 0")
    # Ensure legacy dumps loaded into a newly-initialized schema get accurate coverage & tier backfill
    conn.execute(
        """UPDATE employers SET coverage_status = CASE
               WHEN is_active = 1 THEN 'COLLECTOR_WORKING_WITH_JOBS'
               WHEN ats_platform IS NOT NULL AND ats_platform != 'unsupported' THEN 'ATS_IDENTIFIED'
               WHEN careers_url IS NOT NULL AND TRIM(careers_url) != '' THEN 'URL_FOUND'
               ELSE 'UNCOVERED'
           END
           WHERE coverage_status = 'UNCOVERED'
             AND (is_active = 1 OR (ats_platform IS NOT NULL AND ats_platform != 'unsupported')
                  OR (careers_url IS NOT NULL AND TRIM(careers_url) != ''))"""
    )
    conn.execute(
        """UPDATE employers SET priority_tier = CASE
               WHEN stage_status = 'active_pilot' THEN 'A'
               WHEN is_active = 1 THEN 'B'
               ELSE priority_tier
           END
           WHERE priority_tier = 'C' AND is_active = 1"""
    )


def init_db(db_path):
    with _connect(db_path) as conn:
        conn.executescript(SCHEMA_SQL)
        _ensure_migrations(conn)


def load_db_from_sql(sql_path, db_path):
    """Initialize a fresh SQLite DB at `db_path` from deterministic `sql_path`."""
    if os.path.exists(db_path):
        os.remove(db_path)
    init_db(db_path)
    if sql_path and os.path.exists(sql_path):
        with open(sql_path, encoding="utf-8") as f:
            script = f.read()
        if script.strip():
            with _connect(db_path) as conn:
                conn.executescript(script)
                _ensure_migrations(conn)


def _sql_lit(val):
    if val is None:
        return "NULL"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, (int, float)):
        return repr(val)
    return "'" + str(val).replace("'", "''") + "'"


def export_db_to_sql(db_path, sql_path):
    """Export SQLite DB to a deterministic, Git-diff-friendly SQL dump ordered by PK."""
    os.makedirs(os.path.dirname(os.path.abspath(sql_path)), exist_ok=True)
    lines = [
        "-- Project 74 deterministic SQLite dump (schema 1.0)",
        "BEGIN TRANSACTION;",
        SCHEMA_SQL.strip(),
    ]
    with _connect(db_path) as conn:
        for table, order_col in (("employers", "company_slug"), ("jobs", "canonical_key"), ("scan_health", "id")):
            cols = TABLE_COLUMNS[table]
            col_list = ", ".join(cols)
            rows = conn.execute(f"SELECT {col_list} FROM {table} ORDER BY {order_col} ASC").fetchall()
            if rows:
                lines.append(f"-- {table} ({len(rows)} rows)")
                for r in rows:
                    vals = ", ".join(_sql_lit(r[c]) for c in cols)
                    lines.append(f"INSERT INTO {table} ({col_list}) VALUES ({vals});")
    lines.append("COMMIT;")
    content = "\n".join(lines) + "\n"
    tmp = sql_path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp, sql_path)


# ------------------------------------------------------------------ employers
def upsert_employer(db_path, emp):
    cfg = emp.get("connector_config_json")
    if cfg is not None and not isinstance(cfg, str):
        cfg = json.dumps(cfg, sort_keys=True, ensure_ascii=False)
    batch = (emp.get("scan_batch") or "A").strip().upper()
    cov = emp.get("coverage_status")
    if not cov:
        if emp.get("is_active"):
            cov = "COLLECTOR_WORKING_NO_JOBS"
        elif emp.get("ats_platform") and emp.get("ats_platform") != "unsupported":
            cov = "ATS_IDENTIFIED"
        elif emp.get("careers_url"):
            cov = "URL_FOUND"
        else:
            cov = "UNCOVERED"
    tier = (emp.get("priority_tier") or ("A" if emp.get("stage_status") == "active_pilot" else ("B" if emp.get("is_active") else "C"))).strip().upper()
    with _connect(db_path) as conn:
        conn.execute(
            """INSERT INTO employers (
                   company_slug, company_name, ats_platform, careers_url,
                   connector_config_json, is_active, stage_status, scan_batch,
                   coverage_status, priority_tier, last_checked_at, last_success_at, jobs_found,
                   last_scanned_at, notes
               ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
               ON CONFLICT(company_slug) DO UPDATE SET
                   company_name = excluded.company_name,
                   ats_platform = excluded.ats_platform,
                   careers_url = COALESCE(excluded.careers_url, employers.careers_url),
                   connector_config_json = COALESCE(excluded.connector_config_json, employers.connector_config_json),
                   is_active = excluded.is_active,
                   stage_status = excluded.stage_status,
                   scan_batch = COALESCE(excluded.scan_batch, employers.scan_batch),
                   coverage_status = COALESCE(excluded.coverage_status, employers.coverage_status),
                   priority_tier = COALESCE(excluded.priority_tier, employers.priority_tier),
                   last_checked_at = COALESCE(excluded.last_checked_at, employers.last_checked_at),
                   last_success_at = COALESCE(excluded.last_success_at, employers.last_success_at),
                   jobs_found = COALESCE(excluded.jobs_found, employers.jobs_found),
                   last_scanned_at = COALESCE(excluded.last_scanned_at, employers.last_scanned_at),
                   notes = COALESCE(excluded.notes, employers.notes)""",
            (
                emp["company_slug"],
                emp["company_name"],
                emp["ats_platform"],
                emp.get("careers_url"),
                cfg,
                int(bool(emp.get("is_active", 0))),
                emp.get("stage_status", "staged_for_scoring"),
                batch,
                cov,
                tier,
                emp.get("last_checked_at"),
                emp.get("last_success_at"),
                int(emp.get("jobs_found") or 0),
                emp.get("last_scanned_at"),
                emp.get("notes"),
            ),
        )


def update_employer_coverage(db_path, company_slug, coverage_status, *,
                             checked_at=None, success_at=None, jobs_found=None, priority_tier=None):
    """Update granular coverage verification fields for one employer."""
    now_iso = checked_at or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    with _connect(db_path) as conn:
        conn.execute(
            """UPDATE employers
               SET coverage_status = ?,
                   last_checked_at = ?,
                   last_success_at = COALESCE(?, last_success_at),
                   jobs_found = COALESCE(?, jobs_found),
                   priority_tier = COALESCE(?, priority_tier)
               WHERE company_slug = ?""",
            (coverage_status, now_iso, success_at, jobs_found, priority_tier, company_slug),
        )


def get_active_employers(db_path, batch=None):
    """Return active employers for `batch` ('A', 'B', or None/'all' for all active)."""
    b = (batch or "").strip().upper()
    out = []
    with _connect(db_path) as conn:
        if b in ("A", "B"):
            rows = conn.execute(
                "SELECT * FROM employers WHERE is_active = 1 AND UPPER(scan_batch) = ? ORDER BY company_slug ASC",
                (b,),
            ).fetchall()
        else:
            rows = conn.execute(
                "SELECT * FROM employers WHERE is_active = 1 ORDER BY company_slug ASC"
            ).fetchall()
    for r in rows:
        cfg = json.loads(r["connector_config_json"]) if r["connector_config_json"] else {}
        cfg.setdefault("company_slug", r["company_slug"])
        cfg.setdefault("name", r["company_name"])
        cfg.setdefault("verified_careers_url", r["careers_url"])
        cfg.setdefault("scan_batch", r["scan_batch"])
        if "platform" not in cfg:
            plat = r["ats_platform"]
            cfg["platform"] = "oracle_rc" if plat == "oracle_cloud" else plat
        out.append(cfg)
    return out


def load_active_employers(db_path, batch=None):
    """Alias for get_active_employers (backward compatibility)."""
    return get_active_employers(db_path, batch=batch)


# ------------------------------------------------------------------ jobs / state bridge
def load_state_dict(db_path):
    """Load `jobs` table into the in-memory dict expected by state_manager & run_pilot."""
    jobs = {}
    with _connect(db_path) as conn:
        rows = conn.execute("SELECT * FROM jobs ORDER BY canonical_key ASC").fetchall()
    for r in rows:
        payload = json.loads(r["notification_payload_json"]) if r["notification_payload_json"] else None
        alerted = json.loads(r["alerted_fingerprints_json"]) if r["alerted_fingerprints_json"] else []
        jobs[r["canonical_key"]] = {
            "canonical_key": r["canonical_key"],
            "company_slug": r["company_slug"],
            "requisition_id": r["requisition_id"],
            "title": r["title"],
            "location": r["location"],
            "posted_date": r["posted_date"],
            "apply_url": r["apply_url"],
            "fingerprint": r["fingerprint"],
            "event_id": r["event_id"],
            "classification": r["classification"],
            "state": r["state"],
            "status": r["status"],
            "alerted_fingerprints": alerted,
            "ai_score": r["ai_score"],
            "matched_skills_json": r["matched_skills_json"],
            "skill_gaps_json": r["skill_gaps_json"],
            "alert_status": r["alert_status"],
            "first_seen": r["first_seen"],
            "fingerprint_first_seen": r["fingerprint_first_seen"],
            "last_seen": r["last_seen"],
            "terminal_at": r["terminal_at"],
            "failed_attempts": r["failed_attempts"],
            "dlq_retry_count": r["dlq_retry_count"],
            "next_retry_at": r["next_retry_at"],
            "notification_payload": payload,
            "applied_at": r["applied_at"],
            "source_channel": r["source_channel"] if "source_channel" in r.keys() else "channel_b_direct",
            "score_tier": r["score_tier"] if "score_tier" in r.keys() else None,
        }
    return {"schema_version": "1.0", "jobs": jobs}


def save_state_dict(db_path, state, metadata_by_key=None):
    """Sync in-memory `state['jobs']` into SQLite `jobs` table (preserving extra columns)."""
    metadata_by_key = metadata_by_key or {}
    jobs = state.get("jobs", {})
    with _connect(db_path) as conn:
        existing_rows = {
            r["canonical_key"]: dict(r)
            for r in conn.execute("SELECT * FROM jobs").fetchall()
        }
        # Delete keys pruned from state
        for old_key in set(existing_rows) - set(jobs):
            conn.execute("DELETE FROM jobs WHERE canonical_key = ?", (old_key,))
        for k, e in sorted(jobs.items()):
            prev = existing_rows.get(k, {})
            meta = metadata_by_key.get(k, {})
            payload = e.get("notification_payload")
            p_dict = payload if isinstance(payload, dict) else {}
            company_slug = e.get("company_slug") or meta.get("company_slug") or prev.get("company_slug") or k.split("::", 1)[0]
            req_id = (e.get("requisition_id") or meta.get("requisition_id") or p_dict.get("requisition_id")
                      or prev.get("requisition_id") or (k.split("::", 1)[1] if "::" in k and not k.split("::", 1)[1].startswith("http") else None))
            title = meta.get("title") or p_dict.get("title") or e.get("title") or prev.get("title")
            location = meta.get("location") or p_dict.get("location") or e.get("location") or prev.get("location")
            posted_date = meta.get("posted_date") or p_dict.get("source_posted_date") or e.get("posted_date") or prev.get("posted_date")
            apply_url = meta.get("apply_url") or p_dict.get("apply_url") or e.get("apply_url") or prev.get("apply_url")
            alert_status = e.get("alert_status") or e.get("state")
            source_channel = e.get("source_channel") or meta.get("source_channel") or prev.get("source_channel") or "channel_b_direct"
            score_tier = e.get("score_tier") or prev.get("score_tier")
            conn.execute(
                """INSERT OR REPLACE INTO jobs (
                       canonical_key, company_slug, requisition_id, title, location,
                       posted_date, apply_url, fingerprint, event_id, classification,
                       state, status, alerted_fingerprints_json, ai_score,
                       matched_skills_json, skill_gaps_json, alert_status,
                       first_seen, fingerprint_first_seen, last_seen, terminal_at,
                       failed_attempts, dlq_retry_count, next_retry_at, notification_payload_json,
                       applied_at, source_channel, score_tier
                   ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                (
                    k,
                    company_slug,
                    req_id,
                    title,
                    location,
                    posted_date,
                    apply_url,
                    e["fingerprint"],
                    e["event_id"],
                    e["classification"],
                    e["state"],
                    e.get("status", "open"),
                    json.dumps(e.get("alerted_fingerprints") or [], ensure_ascii=False),
                    e.get("ai_score") if e.get("ai_score") is not None else prev.get("ai_score"),
                    e.get("matched_skills_json") or prev.get("matched_skills_json"),
                    e.get("skill_gaps_json") or prev.get("skill_gaps_json"),
                    alert_status,
                    e["first_seen"],
                    e["fingerprint_first_seen"],
                    e["last_seen"],
                    e.get("terminal_at"),
                    int(e.get("failed_attempts", 0)),
                    int(e.get("dlq_retry_count", 0)),
                    e.get("next_retry_at"),
                    json.dumps(payload, sort_keys=True, ensure_ascii=False) if payload is not None else None,
                    e.get("applied_at") if e.get("applied_at") is not None else prev.get("applied_at"),
                    source_channel,
                    score_tier,
                ),
            )


def update_job_status(db_path, canonical_key, status, applied_at=None):
    """Update a job's tracking status (`applied` / `closed` / `discarded`) and optional `applied_at`."""
    with _connect(db_path) as conn:
        cur = conn.execute(
            """UPDATE jobs
               SET status = ?,
                   applied_at = CASE WHEN ? = 'applied' THEN COALESCE(?, applied_at) ELSE applied_at END,
                   terminal_at = CASE WHEN ? IN ('closed', 'discarded') THEN COALESCE(terminal_at, ?) ELSE terminal_at END
               WHERE canonical_key = ?""",
            (status, status, applied_at, status, applied_at, canonical_key),
        )
        return cur.rowcount > 0


# ------------------------------------------------------------------ scan_health
def record_scan_health(db_path, run_id, health_dict, checked_at):
    """Append per-employer health rows, update employer coverage/timestamps, and bound history."""
    with _connect(db_path) as conn:
        for slug, info in sorted((health_dict.get("employers") or {}).items()):
            errs = info.get("errors") or []
            err_detail = "; ".join(str(x) for x in errs) if errs else None
            jobs_seen = int(info.get("jobs_seen", 0))
            status = info.get("status", "OK")
            conn.execute(
                """INSERT INTO scan_health (run_id, company_slug, status, jobs_seen, error_detail, checked_at)
                   VALUES (?, ?, ?, ?, ?, ?)""",
                (run_id, slug, status, jobs_seen, err_detail, checked_at),
            )
            if status == "OK":
                cov = "COLLECTOR_WORKING_WITH_JOBS" if jobs_seen > 0 else "COLLECTOR_WORKING_NO_JOBS"
                conn.execute(
                    """UPDATE employers
                       SET last_scanned_at = ?, last_checked_at = ?, last_success_at = ?,
                           jobs_found = ?, coverage_status = ?
                       WHERE company_slug = ?""",
                    (checked_at, checked_at, checked_at, jobs_seen, cov, slug),
                )
            else:
                conn.execute(
                    """UPDATE employers
                       SET last_scanned_at = ?, last_checked_at = ?,
                           coverage_status = CASE
                               WHEN ? > 0 THEN 'COLLECTOR_WORKING_WITH_JOBS'
                               ELSE 'COLLECTOR_FAILED'
                           END,
                           jobs_found = CASE WHEN ? > 0 THEN ? ELSE jobs_found END
                       WHERE company_slug = ?""",
                    (checked_at, checked_at, jobs_seen, jobs_seen, jobs_seen, slug),
                )
        conn.execute(
            """DELETE FROM scan_health WHERE id NOT IN (
                   SELECT id FROM scan_health ORDER BY id DESC LIMIT ?
               )""",
            (MAX_HEALTH_ROWS,),
        )


# ------------------------------------------------------------------ transactional concurrency merge
_USER_TERMINAL_STATUSES = ("applied", "discarded", "closed")


def merge_sql_state(remote_sql_path, local_db_path, out_sql_path):
    """Transactionally merge `local_db_path` onto the latest `remote_sql_path` without overwriting
    user-modified Prep Studio job statuses (`applied`, `discarded`, `closed`) or `applied_at`.
    """
    with tempfile.TemporaryDirectory() as td:
        merged_db = os.path.join(td, "merged.db")
        load_db_from_sql(remote_sql_path, merged_db)
        with _connect(merged_db) as mconn, _connect(local_db_path) as lconn:
            # 1. Merge employers (local discovery updates win while preserving non-null fields)
            emp_cols = TABLE_COLUMNS["employers"]
            col_list = ", ".join(emp_cols)
            placeholders = ", ".join("?" for _ in emp_cols)
            for r in lconn.execute(f"SELECT {col_list} FROM employers").fetchall():
                mconn.execute(
                    f"""INSERT INTO employers ({col_list}) VALUES ({placeholders})
                        ON CONFLICT(company_slug) DO UPDATE SET
                            company_name = excluded.company_name,
                            ats_platform = excluded.ats_platform,
                            careers_url = COALESCE(excluded.careers_url, employers.careers_url),
                            connector_config_json = COALESCE(excluded.connector_config_json, employers.connector_config_json),
                            is_active = excluded.is_active,
                            stage_status = excluded.stage_status,
                            scan_batch = COALESCE(excluded.scan_batch, employers.scan_batch),
                            coverage_status = COALESCE(excluded.coverage_status, employers.coverage_status),
                            priority_tier = COALESCE(excluded.priority_tier, employers.priority_tier),
                            last_checked_at = COALESCE(excluded.last_checked_at, employers.last_checked_at),
                            last_success_at = COALESCE(excluded.last_success_at, employers.last_success_at),
                            jobs_found = COALESCE(excluded.jobs_found, employers.jobs_found),
                            last_scanned_at = COALESCE(excluded.last_scanned_at, employers.last_scanned_at),
                            notes = COALESCE(excluded.notes, employers.notes)""",
                    tuple(r[c] for c in emp_cols),
                )

            # 2. Merge jobs while STRICTLY preserving remote Prep Studio status/applied_at
            remote_jobs = {
                r["canonical_key"]: dict(r)
                for r in mconn.execute("SELECT * FROM jobs").fetchall()
            }
            job_cols = TABLE_COLUMNS["jobs"]
            j_col_list = ", ".join(job_cols)
            j_placeholders = ", ".join("?" for _ in job_cols)
            for r in lconn.execute(f"SELECT {j_col_list} FROM jobs").fetchall():
                d = dict(r)
                rem = remote_jobs.get(d["canonical_key"])
                if rem:
                    # Preserve user-modified status & applied_at from Prep Studio
                    if rem.get("status") in _USER_TERMINAL_STATUSES and d.get("status") not in _USER_TERMINAL_STATUSES:
                        d["status"] = rem["status"]
                    if rem.get("applied_at") and not d.get("applied_at"):
                        d["applied_at"] = rem["applied_at"]
                    if rem.get("terminal_at") and not d.get("terminal_at"):
                        d["terminal_at"] = rem["terminal_at"]
                    # Union alerted_fingerprints
                    rem_af = json.loads(rem.get("alerted_fingerprints_json") or "[]")
                    loc_af = json.loads(d.get("alerted_fingerprints_json") or "[]")
                    d["alerted_fingerprints_json"] = json.dumps(sorted(set(rem_af) | set(loc_af)), ensure_ascii=False)
                mconn.execute(
                    f"INSERT OR REPLACE INTO jobs ({j_col_list}) VALUES ({j_placeholders})",
                    tuple(d[c] for c in job_cols),
                )

            # 3. Append new scan_health rows (dedup by run_id + company_slug + checked_at)
            existing_health = {
                (r["run_id"], r["company_slug"], r["checked_at"])
                for r in mconn.execute("SELECT run_id, company_slug, checked_at FROM scan_health").fetchall()
            }
            for r in lconn.execute(
                "SELECT run_id, company_slug, status, jobs_seen, error_detail, checked_at FROM scan_health ORDER BY id ASC"
            ).fetchall():
                key = (r["run_id"], r["company_slug"], r["checked_at"])
                if key not in existing_health:
                    mconn.execute(
                        """INSERT INTO scan_health (run_id, company_slug, status, jobs_seen, error_detail, checked_at)
                           VALUES (?, ?, ?, ?, ?, ?)""",
                        (r["run_id"], r["company_slug"], r["status"], r["jobs_seen"], r["error_detail"], r["checked_at"]),
                    )
                    existing_health.add(key)
            mconn.execute(
                "DELETE FROM scan_health WHERE id NOT IN (SELECT id FROM scan_health ORDER BY id DESC LIMIT ?)",
                (MAX_HEALTH_ROWS,),
            )
        export_db_to_sql(merged_db, out_sql_path)


def compute_daily_metrics(db_path, today_utc=None):
    """Compute operational coverage and daily discovery metrics from SQLite."""
    day = today_utc or datetime.now(timezone.utc).strftime("%Y-%m-%d")
    with _connect(db_path) as conn:
        total_emp = conn.execute("SELECT COUNT(*) FROM employers").fetchone()[0]
        verified_urls = conn.execute(
            "SELECT COUNT(*) FROM employers WHERE careers_url IS NOT NULL AND TRIM(careers_url) != ''"
        ).fetchone()[0]
        cov_rows = dict(
            conn.execute("SELECT coverage_status, COUNT(*) FROM employers GROUP BY coverage_status").fetchall()
        )
        disc_by_ch = dict(
            conn.execute(
                "SELECT COALESCE(source_channel, 'channel_b_direct'), COUNT(*) FROM jobs WHERE substr(first_seen, 1, 10) = ? GROUP BY source_channel",
                (day,),
            ).fetchall()
        )
        india_eligible = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE classification IN ('alert', 'review_needed')"
        ).fetchone()[0]
        shortlisted_75 = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE ai_score IS NOT NULL AND ai_score >= 75"
        ).fetchone()[0]
        priority_85 = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE ai_score IS NOT NULL AND ai_score >= 85"
        ).fetchone()[0]
        manual_review = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE (ai_score IS NOT NULL AND ai_score >= 65 AND ai_score < 75) OR alert_status = 'manual_review'"
        ).fetchone()[0]
        applied_cnt = conn.execute("SELECT COUNT(*) FROM jobs WHERE status = 'applied'").fetchone()[0]

    return {
        "date_utc": day,
        "total_employers": total_emp,
        "verified_career_urls": verified_urls,
        "working_direct_with_jobs": cov_rows.get("COLLECTOR_WORKING_WITH_JOBS", 0),
        "working_direct_no_jobs": cov_rows.get("COLLECTOR_WORKING_NO_JOBS", 0),
        "fallback_covered": cov_rows.get("FALLBACK_COVERED", 0),
        "ats_identified": cov_rows.get("ATS_IDENTIFIED", 0),
        "url_found": cov_rows.get("URL_FOUND", 0),
        "collector_failed": cov_rows.get("COLLECTOR_FAILED", 0),
        "uncovered": cov_rows.get("UNCOVERED", 0) + cov_rows.get("MANUAL_VERIFICATION_REQUIRED", 0),
        "discovered_today_total": sum(disc_by_ch.values()),
        "discovered_today_by_channel": {
            "channel_a_broad": disc_by_ch.get("channel_a_broad", 0),
            "channel_b_direct": disc_by_ch.get("channel_b_direct", 0),
            "channel_c_fallback": disc_by_ch.get("channel_c_fallback", 0),
        },
        "india_eligible_jobs": india_eligible,
        "shortlisted_75_plus": shortlisted_75,
        "priority_85_plus": priority_85,
        "manual_review_65_74": manual_review,
        "confirmed_applications": applied_cnt,
    }


# ------------------------------------------------------------------ migration helper
def migrate_json_state(db_path, seen_jobs_dict, health_dict=None, run_id="migrated", metadata_by_key=None):
    """Migrate existing seen_jobs.json + health.json dicts into SQLite losslessly."""
    init_db(db_path)
    save_state_dict(db_path, seen_jobs_dict, metadata_by_key=metadata_by_key)
    if health_dict and health_dict.get("employers"):
        checked_at = health_dict.get("last_run") or "1970-01-01T00:00:00Z"
        record_scan_health(db_path, run_id, health_dict, checked_at)


# ------------------------------------------------------------------ markdown shortlist
def export_shortlist_markdown(db_path, md_path, batch=None):
    """Generate mobile-friendly SHORTLIST_75_PLUS.md from SQLite with Batch-aware Latest Scan Summary."""
    os.makedirs(os.path.dirname(os.path.abspath(md_path)), exist_ok=True)
    with _connect(db_path) as conn:
        scored = conn.execute(
            """SELECT * FROM jobs
               WHERE ai_score IS NOT NULL AND ai_score >= 75
               ORDER BY ai_score DESC, first_seen DESC, canonical_key ASC"""
        ).fetchall()
        pilot = conn.execute(
            """SELECT * FROM jobs
               WHERE (ai_score IS NULL OR ai_score < 75)
                 AND classification = 'alert'
                 AND state IN ('alert_sent', 'notification_pending')
               ORDER BY COALESCE(posted_date, '') DESC, first_seen DESC, canonical_key ASC"""
        ).fetchall()
        emp_counts = conn.execute(
            "SELECT stage_status, COUNT(*) AS cnt FROM employers GROUP BY stage_status ORDER BY stage_status ASC"
        ).fetchall()
        total_active = conn.execute("SELECT COUNT(*) FROM employers WHERE is_active = 1").fetchone()[0]
        b = (batch or "").strip().upper()
        if b in ("A", "B"):
            batch_active = conn.execute(
                "SELECT COUNT(*) FROM employers WHERE is_active = 1 AND UPPER(scan_batch) = ?", (b,)
            ).fetchone()[0]
            batch_label = f"Batch: {b} ({batch_active}/{total_active} Verified Employers)"
        else:
            batch_label = f"Batch: ALL ({total_active}/{total_active} Verified Employers)"
        latest_run_row = conn.execute("SELECT run_id, checked_at FROM scan_health ORDER BY id DESC LIMIT 1").fetchone()
        latest_inspected = 0
        latest_checked = None
        if latest_run_row:
            latest_checked = latest_run_row["checked_at"]
            latest_inspected = conn.execute(
                "SELECT COALESCE(SUM(jobs_seen), 0) FROM scan_health WHERE run_id = ?",
                (latest_run_row["run_id"],),
            ).fetchone()[0]
        filtered_cnt = conn.execute(
            """SELECT COUNT(*) FROM jobs
               WHERE classification IN ('excluded_seniority', 'excluded_non_india', 'excluded_region')"""
        ).fetchone()[0]
        below_75_cnt = conn.execute(
            "SELECT COUNT(*) FROM jobs WHERE (ai_score IS NOT NULL AND ai_score < 75) OR alert_status = 'below_threshold'"
        ).fetchone()[0]

    metrics = compute_daily_metrics(db_path)
    ch = metrics["discovered_today_by_channel"]
    lines = [
        "# Project 74 — Shortlist (75+ Scored & Active Pilot Alerts)",
        "",
        (
            f"**Latest Scan Summary:** {batch_label} | "
            f"Total Roles Inspected: {latest_inspected} | "
            f"Filtered (>5.5 Yrs / Location): {filtered_cnt} | "
            f"Scored <75: {below_75_cnt} | "
            f"Shortlisted 75+: {len(scored)}"
            + (f" _(checked {latest_checked})_" if latest_checked else "")
        ),
        "",
        (
            f"**Daily Coverage & Progress ({metrics['date_utc']}):** "
            f"Employers: {metrics['total_employers']} | "
            f"Verified URLs: {metrics['verified_career_urls']} | "
            f"Direct Collectors (With Jobs / No Jobs): {metrics['working_direct_with_jobs']} / {metrics['working_direct_no_jobs']} | "
            f"Fallback Covered: {metrics['fallback_covered']} | "
            f"Uncovered: {metrics['uncovered']} | "
            f"Discovered Today: {metrics['discovered_today_total']} "
            f"(Broad: {ch['channel_a_broad']}, Direct: {ch['channel_b_direct']}, Fallback: {ch['channel_c_fallback']}) | "
            f"India-Eligible: {metrics['india_eligible_jobs']} | "
            f"Manual Review (65-74): {metrics['manual_review_65_74']} | "
            f"Priority 85+: {metrics['priority_85_plus']} | "
            f"Confirmed Applications: {metrics['confirmed_applications']}"
        ),
        "",
    ]
    if emp_counts:
        summary = ", ".join(f"`{r['stage_status']}`: {r['cnt']}" for r in emp_counts)
        lines.append(f"**Employer Pipeline:** {summary}")
        lines.append("")

    lines.append(f"## AI-Scored 75+ Shortlist ({len(scored)})")
    lines.append("")
    if not scored:
        lines.append("_No AI-scored roles yet (Milestone 2 scoring pending)._")
    else:
        lines.append("| Score | Company | Role | Location | Posted | Status | Apply | Event ID |")
        lines.append("|---:|---|---|---|---|---|---|---|")
        for r in scored:
            link = f"[Apply]({r['apply_url']})" if r["apply_url"] else "—"
            lines.append(
                f"| {r['ai_score']:.0f} | {r['company_slug']} | {r['title'] or r['requisition_id'] or r['canonical_key']} "
                f"| {r['location'] or '—'} | {r['posted_date'] or '—'} | `{r['status'] or 'open'}` | {link} | `{r['event_id']}` |"
            )

    lines.append("")
    lines.append(f"## Active Pilot Alerts ({len(pilot)})")
    lines.append("")
    if not pilot:
        lines.append("_No active pilot alerts._")
    else:
        lines.append("| Company | Role | Location | Posted | State | Apply | Event ID |")
        lines.append("|---|---|---|---|---|---|---|")
        for r in pilot:
            link = f"[Apply]({r['apply_url']})" if r["apply_url"] else "—"
            lines.append(
                f"| {r['company_slug']} | {r['title'] or r['requisition_id'] or r['canonical_key']} "
                f"| {r['location'] or '—'} | {r['posted_date'] or '—'} | `{r['state']}` | {link} | `{r['event_id']}` |"
            )

    content = "\n".join(lines) + "\n"
    tmp = md_path + ".tmp"
    with open(tmp, "w", encoding="utf-8", newline="\n") as f:
        f.write(content)
    os.replace(tmp, md_path)
