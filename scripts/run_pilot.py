"""Stage A orchestrator: collect -> normalize/gate -> Checkpoint 1 -> notify -> Checkpoint 2.

Stage B (Gemini) and Stage C (Drive/Sheets/resume tailoring) are intentionally NOT implemented.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import json
import logging
import os
import subprocess
import sys
import tempfile
import time
from datetime import datetime, timezone

from connectors import get_collector as get_ats_collector
from connectors import broad_market as ch_a_broad
from connectors import company_intel as ci
from connectors import feed_fallback as ch_c_fallback
from connectors import serpapi_google_jobs as ch_serpapi
from scripts import db_manager as dbm
from scripts import expiration_engine as exp_eng
from scripts import scorer as sc
from scripts import state_manager as sm
from scripts import normalize_and_gate as ng
from scripts import telegram_notifier as tn
from scripts.collectors import greenhouse, lever, enterprise_portal

log = logging.getLogger("project74")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

COLLECTORS = {
    "greenhouse": greenhouse.collect,
    "lever": lever.collect,
    "workday": enterprise_portal.collect,
    "oracle_rc": enterprise_portal.collect,
}


class RedactFilter(logging.Filter):
    def filter(self, record):
        record.msg = tn.redact(record.getMessage())
        record.args = ()
        return True


def load_json(path):
    with open(path, encoding="utf-8") as f:
        return json.load(f)


_PII_PROFILE_KEYS = frozenset({"email", "phone", "mobile", "linkedin", "address", "full_name", "name"})


def load_runtime_candidate_profile(state_dir=None, fallback_path=None):
    """Load non-PII candidate profile from `state_dir/candidate_profile.json` (private state repo)
    first if present and valid JSON, falling back to `CANDIDATE_PROFILE_JSON` env var / local file.
    Never logs profile contents.
    """
    if state_dir:
        state_prof = os.path.join(state_dir, "candidate_profile.json")
        if os.path.exists(state_prof):
            try:
                with open(state_prof, encoding="utf-8") as f:
                    data = json.load(f)
                if isinstance(data, dict) and (data.get("skills") or data.get("core_skills") or data.get("experience")):
                    return {k: v for k, v in data.items() if k.lower() not in _PII_PROFILE_KEYS}
            except (OSError, ValueError):
                pass
    return sc.load_candidate_profile(fallback_path)


def load_dotenv(path):
    """Local-only .env loader (file is git-ignored)."""
    if not os.path.exists(path):
        return
    for line in open(path, encoding="utf-8"):
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def git_checkpoint(state_dir, message, files=("project74.sql", "SHORTLIST_75_PLUS.md"),
                   target_branch=None, db_path=None, max_retries=3, push_timeout=45):
    """Transactionally merge latest remote state (preserving Prep Studio user-owned fields)
    and commit+push ONLY when files changed. Handles non-fast-forward rejection AND uncertain
    push timeout by re-fetching remote state, inspecting remote content, re-merging, and retrying
    with bounded attempts. Raises CheckpointError on failure.
    """
    branch = target_branch or os.environ.get("STATE_GIT_BRANCH", "state")

    def git(*a, timeout=30):
        return subprocess.run(["git", "-C", state_dir, *a], capture_output=True, text=True, timeout=timeout)

    def _merge_from_remote():
        if not (db_path and os.path.exists(db_path)):
            return
        fetch_r = git("fetch", "origin", branch)
        if fetch_r.returncode != 0:
            return
        show_r = git("show", f"origin/{branch}:project74.sql")
        if show_r.returncode != 0 or not show_r.stdout.strip():
            return
        remote_sql = os.path.join(state_dir, ".remote_project74.sql")
        with open(remote_sql, "w", encoding="utf-8", newline="\n") as f:
            f.write(show_r.stdout)
        local_sql = os.path.join(state_dir, "project74.sql")
        dbm.merge_sql_state(remote_sql, db_path, local_sql)
        try:
            os.remove(remote_sql)
        except OSError:
            pass
        merged_db = db_path + ".merged"
        dbm.load_db_from_sql(local_sql, merged_db)
        dbm.export_shortlist_markdown(merged_db, os.path.join(state_dir, "SHORTLIST_75_PLUS.md"))
        try:
            os.remove(merged_db)
        except OSError:
            pass

    try:
        for attempt in range(max_retries):
            _merge_from_remote()

            if git("add", *files).returncode != 0:
                raise sm.CheckpointError("git add failed")
            if git("diff", "--cached", "--quiet").returncode == 0:
                return False  # no change -> already in sync
            if git("commit", "-m", message).returncode != 0:
                raise sm.CheckpointError("git commit failed")
            local_head = git("rev-parse", "HEAD").stdout.strip()
            try:
                push_r = git("push", "origin", f"HEAD:{branch}", timeout=push_timeout)
                if push_r.returncode == 0:
                    return True
                err_msg = push_r.stderr.strip()
            except subprocess.TimeoutExpired:
                # Uncertain timeout: inspect remote HEAD first before retrying
                git("fetch", "origin", branch)
                remote_head = git("rev-parse", f"origin/{branch}").stdout.strip()
                if remote_head and remote_head == local_head:
                    return True
                err_msg = "git push timeout (uncertain)"

            if attempt < max_retries - 1:
                git("fetch", "origin", branch)
                git("reset", "--mixed", f"origin/{branch}")
                continue
            raise sm.CheckpointError(f"git push failed after {max_retries} attempts: {err_msg}")
        return False
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise sm.CheckpointError(str(exc))


def _collect_one(emp, collectors, rules, known_keys):
    h = {"status": "OK", "jobs_seen": 0, "errors": []}
    try:
        lf = None
        if emp.get("india_prefiltered"):
            # list-level region pre-filter ONLY (saves detail fetches); never confirms India
            lf = lambda text: ng.gate_location(f"{text}, India", None, rules) != "out_of_region"
        plat = emp["platform"]
        if plat in collectors:
            res = collectors[plat](emp, title_filter=lambda t: ng.gate_role(t, rules),
                                   location_filter=lf, known_keys=known_keys)
            h.update(status=res["status"], jobs_seen=len(res["jobs"]), errors=res["errors"][:5])
            jobs = res["jobs"]
        else:
            ext = get_ats_collector(plat)
            if ext is None:
                h.update(status="SCAN_INCOMPLETE", errors=[f"unsupported platform: {plat}"])
                jobs = []
            else:
                outcome = ext.collect(emp, title_filter=lambda t: ng.gate_role(t, rules), seen_keys=known_keys)
                h.update(
                    status="SCAN_INCOMPLETE" if outcome.incomplete else "OK",
                    jobs_seen=len(outcome.jobs),
                    errors=outcome.errors[:5],
                )
                jobs = outcome.jobs
    except Exception as exc:  # isolation boundary
        h.update(status="SCAN_INCOMPLETE", errors=[f"{type(exc).__name__}"])
        jobs = []
    return emp, h, jobs


def run(employers, rules, state_path, health_path, now, collectors=None, verify=None, send=None,
        checkpoint=None, replay_key=None, replay_batch=0, dry_run=False, max_alerts=None, standard_only=False,
        db_path=None, sql_path=None, md_path=None, run_id=None,
        scorer=None, candidate_profile=None, max_min_experience_years=None, batch=None,
        enable_broad_market=False, enable_fallback=False, broad_fetcher=None, fallback_fetcher=None,
        enable_serpapi=False, force_serpapi=False, serpapi_fetcher=None,
        enable_company_intel=False, enable_url_liveness=False, enable_usage_logging=False):
    run_started_mono = time.monotonic()
    gemini_calls_run = 0
    collectors = collectors or COLLECTORS
    custom_verify = verify
    use_db = db_path is not None
    if checkpoint is None:
        checkpoint = (lambda phase: None) if use_db else (lambda phase: sm.save_state(state_path, state))
    summary = {"new": 0, "updated": 0, "duplicate": 0, "superseded": 0, "sent": 0, "failed": 0,
               "excluded": 0, "scored": 0, "shortlisted": 0, "manual_review": 0, "below_threshold": 0, "pending_score": 0,
               "channel_a_jobs": 0, "channel_b_jobs": 0, "channel_c_jobs": 0, "serpapi": None,
               "alerts_aborted": False, "checkpoint2_failed": False, "recovery": None}

    if use_db:
        if sql_path and not os.path.exists(db_path):
            dbm.load_db_from_sql(sql_path, db_path)
        else:
            dbm.init_db(db_path)
        state = dbm.load_state_dict(db_path)
    else:
        state, summary["recovery"] = sm.load_state(state_path)
    health = {"schema_version": "1.0", "last_run": sm.iso(now), "employers": {}}
    metadata_by_key = {}

    exp_cap = max_min_experience_years
    if exp_cap is None and candidate_profile is not None:
        exp_cap = sc.get_max_experience_years(candidate_profile, default=5.5)

    # Known keys exclude pending_score items so they can be re-fetched & scored when quota returns
    known_keys = {k for k, e in state["jobs"].items() if e.get("alert_status") != "pending_score"}

    # ---- Channel B: collect concurrently across active employers (errors isolated per employer)
    if len(employers) > 1:
        with ThreadPoolExecutor(max_workers=min(6, len(employers))) as pool:
            collected = list(pool.map(lambda e: _collect_one(e, collectors, rules, known_keys), employers))
    else:
        collected = [_collect_one(e, collectors, rules, known_keys) for e in employers]

    # Build unified work stream of (emp, raw_job) from Channels B, A, and C
    unified_items = []
    for emp, h, jobs in collected:
        health["employers"][emp["company_slug"]] = h
        summary["channel_b_jobs"] += len(jobs)
        for raw in jobs:
            raw.setdefault("source_channel", "channel_b_direct")
            unified_items.append((emp, raw))

    # ---- Channel A: Broad India Market Discovery
    if enable_broad_market:
        try:
            fn_a = broad_fetcher or ch_a_broad.discover_broad_market
            a_items, a_errs = fn_a(title_filter=lambda t: ng.gate_role(t, rules))
            health["employers"]["__channel_a_broad__"] = {
                "status": "OK" if not a_errs else "SCAN_INCOMPLETE",
                "jobs_seen": len(a_items),
                "errors": a_errs[:5],
            }
            summary["channel_a_jobs"] += len(a_items)
            for emp_stub, raw in a_items:
                raw["source_channel"] = "channel_a_broad"
                unified_items.append((emp_stub, raw))
        except Exception as exc:
            health["employers"]["__channel_a_broad__"] = {
                "status": "SCAN_INCOMPLETE", "jobs_seen": 0, "errors": [type(exc).__name__]
            }

    # ---- Channel C: Employer-Whitelisted Fallback Discovery (for uncovered employers)
    fallback_covered_slugs = set()
    if enable_fallback and use_db:
        try:
            with dbm._connect(db_path) as conn:
                uncovered_emps = [
                    dict(r) for r in conn.execute(
                        "SELECT company_slug, company_name, careers_url FROM employers WHERE is_active = 0 ORDER BY company_slug ASC"
                    ).fetchall()
                ]
            fn_c = fallback_fetcher or ch_c_fallback.discover_fallback_employers
            c_by_slug, fallback_covered_slugs, c_errs = fn_c(
                uncovered_emps, title_filter=lambda t: ng.gate_role(t, rules)
            )
            c_total = sum(len(v) for v in c_by_slug.values())
            health["employers"]["__channel_c_fallback__"] = {
                "status": "OK" if not c_errs else "SCAN_INCOMPLETE",
                "jobs_seen": c_total,
                "errors": c_errs[:5],
            }
            summary["channel_c_jobs"] += c_total
            for slug, pairs in c_by_slug.items():
                for emp_stub, raw in pairs:
                    raw["source_channel"] = "channel_c_fallback"
                    unified_items.append((emp_stub, raw))
        except Exception as exc:
            health["employers"]["__channel_c_fallback__"] = {
                "status": "SCAN_INCOMPLETE", "jobs_seen": 0, "errors": [type(exc).__name__]
            }

    # ---- SerpApi Google Jobs India (Channels A & C, cron-delay-safe <= 1 run/day, <= 7 calls/day)
    already_ran_serpapi = dbm.has_serpapi_run_today(db_path, now.strftime("%Y-%m-%d")) if use_db else False
    if enable_serpapi and ch_serpapi.should_run_serpapi_today(now_utc=now, already_ran_today=already_ran_serpapi, force=force_serpapi):
        try:
            reg_emps = []
            if use_db:
                with dbm._connect(db_path) as conn:
                    reg_emps = [
                        dict(r) for r in conn.execute(
                            "SELECT company_slug, company_name, careers_url, coverage_status FROM employers ORDER BY company_slug ASC"
                        ).fetchall()
                    ]
            fn_serp = serpapi_fetcher or ch_serpapi.run_serpapi_google_jobs
            s_res = fn_serp(reg_emps, now_utc=now)
            s_items = s_res.get("items") or []
            s_errs = s_res.get("errors") or []
            s_acct = s_res.get("accounting") or {}
            health["employers"]["__serpapi_google_jobs__"] = {
                "status": "OK" if s_res.get("status") in ("OK", "SKIPPED_NO_CREDENTIALS") else "SCAN_INCOMPLETE",
                "jobs_seen": len(s_items),
                "errors": [f"calls={s_acct.get('total_http_requests', 0)}"] + s_errs[:4],
            }
            summary["serpapi"] = {
                "status": s_res.get("status"),
                "accounting": s_acct,
                "funnel": s_res.get("funnel"),
            }
            # Only mark non-direct employers as FALLBACK_COVERED (never downgrade working direct collectors)
            direct_working = {
                e["company_slug"] for e in reg_emps
                if e.get("coverage_status") in ("COLLECTOR_WORKING_WITH_JOBS", "COLLECTOR_WORKING_NO_JOBS")
            }
            for matched_slug in s_res.get("matched_registry_slugs") or []:
                if matched_slug not in direct_working:
                    fallback_covered_slugs.add(matched_slug)
            for emp_stub, raw in s_items:
                if raw.get("source_channel") == "channel_c_fallback":
                    summary["channel_c_jobs"] += 1
                else:
                    summary["channel_a_jobs"] += 1
                unified_items.append((emp_stub, raw))
        except Exception as exc:
            health["employers"]["__serpapi_google_jobs__"] = {
                "status": "SCAN_INCOMPLETE", "jobs_seen": 0, "errors": [type(exc).__name__]
            }

    seen_keys_by_employer = {}
    for emp, raw in unified_items:
        rec = ng.classify(ng.normalize_job(raw, emp, rules, now), rules, now,
                          max_min_experience_years=exp_cap)
        src_channel = raw.get("source_channel") or "channel_b_direct"
        if src_channel == "channel_b_direct":
            seen_keys_by_employer.setdefault(rec["company_slug"], set()).add(rec["canonical_key"])
        rec["source_channel"] = src_channel
        jd_comp = raw.get("jd_completeness") or dbm.classify_jd_completeness(
            source_channel=src_channel,
            description=rec.get("description"),
            detail_verified=rec.get("detail_verified", False),
        )
        rec["jd_completeness"] = jd_comp
        src_tier = raw.get("apply_source_tier") or ("direct_ats" if src_channel == "channel_b_direct" else None)
        src_name = raw.get("apply_source_name") or (emp.get("platform", "Direct ATS").title() if src_channel == "channel_b_direct" else None)
        metadata_by_key[rec["canonical_key"]] = {
            "company_slug": rec["company_slug"],
            "requisition_id": rec.get("requisition_id"),
            "title": rec.get("title"),
            "location": rec["structured_location"]["text"],
            "posted_date": rec.get("source_posted_date"),
            "apply_url": rec.get("canonical_apply_url"),
            "source_channel": src_channel,
            "jd_completeness": jd_comp,
            "salary_text": rec.get("salary_text"),
            "experience_text": rec.get("experience_text"),
            "experience_typo_suspect": rec.get("experience_typo_suspect", 0),
            "experience_typo_note": rec.get("experience_typo_note"),
            "apply_source_tier": src_tier,
            "apply_source_name": src_name,
        }
        existing = state["jobs"].get(rec["canonical_key"])
        if existing:
            exp_eng.mark_reappeared_if_expired(existing)
        needs_rescore = (scorer is not None and existing is not None
                         and existing["fingerprint"] == rec["fingerprint"]
                         and existing.get("alert_status") == "pending_score"
                         and existing.get("ai_score") is None)
        if existing and existing["fingerprint"] == rec["fingerprint"] and not needs_rescore:
            existing["last_seen"] = sm.iso(now)
            if rec["classification"] != ng.CLS_ALERT:   # alert->review/excluded only; link status unknown here
                sm.reclassify_unsent(existing, rec, now)
            summary["duplicate"] += 1
            continue
        if existing and rec["fingerprint"] in existing.get("alerted_fingerprints", []):
            sm.upsert_record(state, rec, now)
            summary["duplicate"] += 1
            continue
        if rec["classification"] in (ng.CLS_ALERT, ng.CLS_REVIEW):
            if custom_verify is not None:
                status, detail = custom_verify(rec["canonical_apply_url"], emp["host_allowlist"])
            else:
                status, detail = ng.verify_link(rec["canonical_apply_url"], emp["host_allowlist"], rules,
                                                detail_verified=rec.get("detail_verified", False))
            ng.apply_link_result(rec, status, detail)

        # ---- Stage B AI match scoring & 5-tier shortlist gating (only for non-excluded roles)
        score_outcome = None
        if scorer is not None and rec["classification"] in (ng.CLS_ALERT, ng.CLS_REVIEW):
            if existing and existing["fingerprint"] == rec["fingerprint"] and existing.get("ai_score") is not None:
                score_outcome = {
                    "status": "scored",
                    "score": existing["ai_score"],
                    "matched_skills": json.loads(existing.get("matched_skills_json") or "[]"),
                    "skill_gaps": json.loads(existing.get("skill_gaps_json") or "[]"),
                    "rationale": "",
                }
            else:
                fn = scorer.score_job if hasattr(scorer, "score_job") else scorer
                gemini_calls_run += 1
                score_outcome = fn(rec, candidate_profile)
                if score_outcome.get("status") == "scored":
                    summary["scored"] += 1

            if score_outcome.get("status") == "scored":
                rec["ai_score"] = score_outcome["score"]
                rec["matched_skills"] = score_outcome.get("matched_skills") or []
                rec["skill_gaps"] = score_outcome.get("skill_gaps") or []
                rec["rationale"] = score_outcome.get("rationale") or ""
                if score_outcome.get("role_one_liner"):
                    rec["role_one_liner"] = score_outcome["role_one_liner"]
                if score_outcome.get("salary_text") and not rec.get("salary_text"):
                    rec["salary_text"] = score_outcome["salary_text"]
                    metadata_by_key[rec["canonical_key"]]["salary_text"] = score_outcome["salary_text"]
                if score_outcome.get("experience_text") and not rec.get("experience_text"):
                    rec["experience_text"] = score_outcome["experience_text"]
                    metadata_by_key[rec["canonical_key"]]["experience_text"] = score_outcome["experience_text"]
                # Enrich company_profiles ONLY for jobs scoring >= 65 (cached 90 days)
                if use_db and score_outcome["score"] >= 65:
                    ckey = ci.normalize_company_key(rec["company_slug"])
                    prof = dbm.get_company_profile(db_path, ckey)
                    if enable_company_intel and not dbm.is_company_profile_fresh(db_path, ckey, max_age_days=90, now_utc=now):
                        prof = ci.enrich_company_profile(ckey, rec["company_name"], now_utc=now)
                        dbm.upsert_company_profile(db_path, prof)
                    if prof:
                        rec["company_intel_line"] = ci.format_telegram_intel_line(prof)

        if needs_rescore:
            action = "updated"
            e = existing
            e["last_seen"] = sm.iso(now)
            e["classification"] = rec["classification"]
        else:
            action = sm.upsert_record(state, rec, now)
            e = state["jobs"][rec["canonical_key"]]
        e["source_channel"] = src_channel
        if rec.get("salary_text"):
            e["salary_text"] = rec["salary_text"]
        if rec.get("experience_text"):
            e["experience_text"] = rec["experience_text"]
        if rec.get("experience_typo_suspect"):
            e["experience_typo_suspect"] = 1
            e["experience_typo_note"] = rec.get("experience_typo_note")

        if score_outcome is not None:
            if score_outcome.get("status") == "pending_score":
                e["state"] = "discovered"
                e["notification_payload"] = None
                e["alert_status"] = "pending_score"
                e["score_tier"] = None
                summary["pending_score"] += 1
            else:
                score_val = score_outcome["score"]
                tier, alert_st, should_notify = ng.classify_score_tier(score_val)
                e["ai_score"] = score_val
                e["score_tier"] = tier
                e["jd_completeness"] = jd_comp
                if rec.get("role_one_liner"):
                    e["role_one_liner"] = rec["role_one_liner"]
                if jd_comp in ("full", "manual_full"):
                    e["validated_score"] = score_val
                elif jd_comp == "snippet_only":
                    e["preliminary_score"] = score_val
                e["matched_skills_json"] = json.dumps(score_outcome.get("matched_skills") or [], ensure_ascii=False)
                e["skill_gaps_json"] = json.dumps(score_outcome.get("skill_gaps") or [], ensure_ascii=False)
                e["alert_status"] = alert_st
                if should_notify:
                    if e["state"] == "discovered" and rec["fingerprint"] not in e.get("alerted_fingerprints", []):
                        e["state"] = "notification_pending"
                        e["notification_payload"] = sm.make_payload(rec)
                    summary["shortlisted"] += 1
                elif alert_st == "manual_review":
                    e["state"] = "discovered"
                    e["notification_payload"] = None
                    summary["manual_review"] += 1
                else:
                    e["state"] = "discovered"
                    e["notification_payload"] = None
                    summary["below_threshold"] += 1

        if ng.is_excluded(rec["classification"]):
            summary["excluded"] += 1
        key = "superseded" if action == "superseded_pending" else action
        summary[key] += 1

    sm.prune(state, now)
    # ---- Safe Job Expiration Engine (never deletes dedup history)
    exp_eng.apply_direct_ats_expiration(state["jobs"], health["employers"], seen_keys_by_employer, now)
    exp_eng.apply_broad_market_ttl(state["jobs"], now)
    if enable_url_liveness:
        exp_eng.run_65_plus_url_liveness(state["jobs"], now)
    # sweep unsent queue under the current location rules (items may not reappear in a narrowed scan;
    # queued items were India-confirmed when queued, so re-test the stored location text only)
    for e in state["jobs"].values():
        p = e.get("notification_payload")
        if p and e["state"] in ("notification_pending", "dlq_retryable") and e["classification"] == ng.CLS_ALERT:
            if ng.gate_location(f"{p.get('location', '')}, India", None, rules) == "out_of_region":
                sm.reclassify_unsent(e, {"classification": ng.CLS_EXCL_REGION,
                                         "reasons": ["outside South India"]}, now)
                summary["excluded"] += 1
    health_dirty = True

    # ---- Checkpoint 1: pending + payload must be durable BEFORE any alert
    try:
        if use_db:
            dbm.save_state_dict(db_path, state, metadata_by_key)
            dbm.record_scan_health(db_path, run_id or sm.iso(now), health, sm.iso(now))
            for fb_slug in fallback_covered_slugs:
                dbm.update_employer_coverage(db_path, fb_slug, "FALLBACK_COVERED", checked_at=sm.iso(now), success_at=sm.iso(now))
            if enable_usage_logging:
                serp_calls = ((summary.get("serpapi") or {}).get("accounting") or {}).get("total_http_requests", 0)
                serp_acct = ch_serpapi.fetch_serpapi_account_usage()
                elapsed_min = max(0.05, (time.monotonic() - run_started_mono) / 60.0)
                dbm.record_usage_log(db_path, {
                    "recorded_at": sm.iso(now),
                    "workflow_name": os.environ.get("GITHUB_WORKFLOW") or "pilot-discovery",
                    "github_minutes": round(elapsed_min, 2),
                    "serpapi_calls_run": int(serp_calls),
                    "serpapi_month_used": serp_acct["month_used"] if serp_acct else None,
                    "serpapi_month_limit": serp_acct["month_limit"] if serp_acct else 250,
                    "gemini_calls_run": gemini_calls_run,
                    "jobs_scored": summary["scored"],
                })
            if sql_path:
                dbm.export_db_to_sql(db_path, sql_path)
            if md_path:
                dbm.export_shortlist_markdown(db_path, md_path, batch=batch)
        else:
            sm.save_state(state_path, state)
            with open(health_path, "w", encoding="utf-8") as f:
                json.dump(health, f, sort_keys=True, indent=1)
        checkpoint("1")
    except Exception as exc:
        log.error("Checkpoint 1 failed; alerting aborted: %s", type(exc).__name__)
        summary["alerts_aborted"] = True
        return state, health, summary

    # ---- notify
    due = sm.due_entries(state, now, replay_key, replay_batch)
    # standard alerts first, then review items; optional cap on a first-batch live test
    due.sort(key=lambda k: state["jobs"][k]["classification"] != ng.CLS_ALERT)
    if standard_only:
        due = [k for k in due if state["jobs"][k]["classification"] == ng.CLS_ALERT]
    if max_alerts is not None:
        due = due[:max_alerts]
    for key in due:
        e = state["jobs"][key]
        text = tn.format_message(e["notification_payload"], first_seen=e["first_seen"])
        if dry_run or send is None:
            print("---- DRY RUN ----\n" + text)
            continue
        ok, detail = send(text)
        if ok:
            sm.mark_sent(e)
            summary["sent"] += 1
        else:
            sm.mark_failed(e, now)
            summary["failed"] += 1

    # ---- Checkpoint 2
    if not dry_run:
        try:
            if use_db:
                dbm.save_state_dict(db_path, state, metadata_by_key)
                if sql_path:
                    dbm.export_db_to_sql(db_path, sql_path)
                if md_path:
                    dbm.export_shortlist_markdown(db_path, md_path, batch=batch)
            else:
                sm.save_state(state_path, state)
            checkpoint("2")
        except Exception as exc:
            log.error("Checkpoint 2 failed (alerts may repeat next run): %s", type(exc).__name__)
            summary["checkpoint2_failed"] = True
    return state, health, summary


def main(argv=None):
    ap = argparse.ArgumentParser()
    ap.add_argument("--state-dir", default=os.path.join(ROOT, "state_local"))
    ap.add_argument("--dry-run", action="store_true", help="print alerts instead of sending")
    ap.add_argument("--replay-dlq-key", default="")
    ap.add_argument("--replay-dlq-batch", type=int, default=0)
    ap.add_argument("--max-alerts", type=int, default=None, help="cap alerts sent this run (first-batch test)")
    ap.add_argument("--standard-only", action="store_true", help="send only standard alerts (hold [REVIEW NEEDED])")
    ap.add_argument("--batch", choices=["A", "B", "all"], default="all", help="employer scan batch (A, B, or all)")
    ap.add_argument("--enable-broad-market", action="store_true", help="enable Channel A broad India market discovery")
    ap.add_argument("--enable-fallback", action="store_true", help="enable Channel C employer-whitelisted fallback")
    ap.add_argument("--enable-serpapi", action="store_true", help="enable budget-guarded SerpApi Google Jobs India (Channels A & C)")
    ap.add_argument("--force-serpapi", action="store_true", help="run SerpApi immediately regardless of UTC schedule slot")
    args = ap.parse_args(argv)

    logging.basicConfig(level=logging.INFO, format="%(levelname)s %(message)s")
    for h in logging.getLogger().handlers:
        h.addFilter(RedactFilter())
    load_dotenv(os.path.join(ROOT, ".env"))

    rules = load_json(os.path.join(ROOT, "config", "filter_rules.json"))
    token, chat = os.environ.get("TELEGRAM_BOT_TOKEN"), os.environ.get("TELEGRAM_CHAT_ID")
    dry = args.dry_run or not (token and chat)
    send = None if dry else (lambda text: tn.send_message(token, chat, text))
    os.makedirs(args.state_dir, exist_ok=True)
    use_git = os.environ.get("STATE_GIT") == "1"

    sql_path = os.path.join(args.state_dir, "project74.sql")
    md_path = os.path.join(args.state_dir, "SHORTLIST_75_PLUS.md")
    db_path = (os.path.join(tempfile.gettempdir(), "project74_runtime.db") if use_git
               else os.path.join(args.state_dir, "project74.db"))
    dbm.load_db_from_sql(sql_path, db_path)
    employers = dbm.get_active_employers(db_path, batch=args.batch)
    if not employers and args.batch == "all":
        employers = load_json(os.path.join(ROOT, "config", "pilot_employers.json"))["employers"]

    now = datetime.now(timezone.utc)
    run_id = os.environ.get("GITHUB_RUN_ID") or sm.iso(now)
    profile = load_runtime_candidate_profile(args.state_dir, os.path.join(ROOT, "candidate_profile.json"))
    gemini_scorer = sc.GeminiScorer() if (profile is not None or os.environ.get("GEMINI_API_KEY")) else None
    ckpt = (lambda phase: git_checkpoint(args.state_dir, f"state checkpoint {phase}", db_path=db_path)) if use_git else (lambda phase: None)
    en_broad = args.enable_broad_market or os.environ.get("ENABLE_BROAD_MARKET") == "1"
    en_fb = args.enable_fallback or os.environ.get("ENABLE_FALLBACK") == "1"
    en_serp = args.enable_serpapi or os.environ.get("ENABLE_SERPAPI") == "1"
    force_serp = args.force_serpapi or os.environ.get("FORCE_SERPAPI") == "1"
    _, _, summary = run(
        employers, rules, os.path.join(args.state_dir, "seen_jobs.json"),
        os.path.join(args.state_dir, "health.json"), now,
        send=send, checkpoint=ckpt, replay_key=args.replay_dlq_key or None,
        replay_batch=min(args.replay_dlq_batch, sm.MAX_REPLAY_BATCH), dry_run=dry,
        max_alerts=args.max_alerts, standard_only=args.standard_only,
        db_path=db_path, sql_path=sql_path, md_path=md_path, run_id=run_id,
        scorer=gemini_scorer, candidate_profile=profile, batch=args.batch,
        enable_broad_market=en_broad, enable_fallback=en_fb,
        enable_serpapi=en_serp, force_serpapi=force_serp,
        enable_company_intel=True, enable_url_liveness=True, enable_usage_logging=True)
    print(json.dumps(summary))
    return 1 if summary["alerts_aborted"] else 0


if __name__ == "__main__":
    sys.exit(main())
