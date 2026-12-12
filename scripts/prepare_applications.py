"""Local offline PII-safe application prep generator & status tracking CLI (Stage B Milestone 3).

Outputs live strictly in git-ignored `shortlisted_prep/`. Never copies PDFs or PII into Git.
"""
import argparse
from datetime import datetime, timezone
import json
import os
import re
import sqlite3
import sys

from scripts import db_manager as dbm
from scripts import scorer as sc

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
DEFAULT_RESUME_PDF = os.environ.get("RESUME_PDF_PATH", "")


def extract_resume_text(path):
    """Read text from a local PDF (via pypdf) or plain text/markdown file."""
    if not path or not os.path.exists(path):
        return ""
    if path.lower().endswith(".pdf"):
        from pypdf import PdfReader
        reader = PdfReader(path)
        return "\n".join((page.extract_text() or "") for page in reader.pages)
    with open(path, encoding="utf-8") as f:
        return f.read()


def extract_resume_bullets(resume_text):
    """Extract clean accomplishment lines grounded verbatim in the candidate's resume."""
    bullets = []
    for raw in (resume_text or "").splitlines():
        line = re.sub(r"\s+", " ", raw).strip()
        if not line:
            continue
        is_bullet = line.startswith(("•", "-", "*", "▪", "–")) or len(line) >= 55
        cleaned = line.lstrip("•-*▪– ").strip()
        # Skip short headers or contact lines (email/phone/linkedin)
        if not is_bullet or len(cleaned) < 35:
            continue
        if re.search(r"@|linkedin\.com|github\.com|\+\d{2}[\s-]?\d{4}", cleaned, re.I):
            continue
        if cleaned not in bullets:
            bullets.append(cleaned)
    return bullets


def select_relevant_bullets(bullets, matched_skills, title="", limit=5):
    """Rank grounded resume bullets by keyword overlap with matched skills & job title."""
    tokens = set()
    for s in list(matched_skills or []) + [title or ""]:
        for w in re.findall(r"[a-z0-9]{3,}", str(s).lower()):
            tokens.add(w)
    scored = []
    for idx, b in enumerate(bullets):
        low = b.lower()
        hits = sum(1 for t in tokens if t in low)
        scored.append((-hits, idx, b))
    scored.sort()
    return [b for _, _, b in scored[:limit]]


def _safe_folder_name(company_slug, req_id, canonical_key):
    tail = req_id or canonical_key.split("::", 1)[-1]
    raw = f"{company_slug}_{tail}"
    return re.sub(r"[^A-Za-z0-9._-]+", "_", raw).strip("_")[:80]


def render_prep_brief(job, profile, resume_bullets):
    """Render a truthful, JD-aligned Markdown prep brief grounded strictly in the resume & profile."""
    matched = json.loads(job["matched_skills_json"]) if job.get("matched_skills_json") else []
    gaps = json.loads(job["skill_gaps_json"]) if job.get("skill_gaps_json") else []
    top_bullets = select_relevant_bullets(resume_bullets, matched, job.get("title") or "", limit=5)

    exp_yrs = (profile or {}).get("experience_years", 3.5)
    domains = (profile or {}).get("domain_experience") or []
    core_skills = (profile or {}).get("core_skills") or []

    matched_str = ", ".join(matched[:5]) if matched else ", ".join(core_skills[:5])
    gaps_list = "\n".join(f"- {g}" for g in gaps) if gaps else "- None flagged"
    matched_list = "\n".join(f"- {m}" for m in matched) if matched else "- See core skills below"
    bullets_md = "\n".join(f"- {b}" for b in top_bullets) if top_bullets else "- _(Provide local resume PDF to populate verbatim highlights)_"

    role_title = job.get("title") or job.get("requisition_id") or job["canonical_key"]
    company = job.get("company_slug", "")
    score = job.get("ai_score")
    score_str = f"{float(score):.0f}/100" if score is not None else "n/a"

    summary = (
        f"Business Analyst with ~{exp_yrs:g} years of enterprise delivery experience across "
        f"{', '.join(domains[:4]) if domains else 'ERP/CRM and service operations'}. "
        f"Hands-on strengths aligned to this role: {matched_str}."
    )

    cover_note = (
        f"Hi Hiring Team,\n\n"
        f"I am applying for the {role_title} position ({job.get('requisition_id') or job['canonical_key']}) "
        f"at {company.title()}. With ~{exp_yrs:g} years of experience delivering enterprise Business Analysis "
        f"initiatives ({', '.join(domains[:3]) if domains else 'enterprise systems & operations'}), "
        f"my background aligns closely with your needs in {matched_str}.\n\n"
        f"In my current work, I partner directly with business and technical stakeholders to translate "
        f"complex workflows into clear BRDs/FRDs, drive UAT, and build automated SQL/Excel/Power Query "
        f"reporting. I would welcome the opportunity to discuss how I can contribute to your team.\n\n"
        f"Best regards,"
    )

    lines = [
        f"# Application Prep Brief — {role_title} ({company})",
        "",
        "## 1. Role Summary",
        f"- **Canonical Key:** `{job['canonical_key']}`",
        f"- **Requisition ID:** `{job.get('requisition_id') or 'n/a'}`",
        f"- **Location:** {job.get('location') or '—'}",
        f"- **Posted Date:** {job.get('posted_date') or '—'}",
        f"- **AI Fit Score:** **{score_str}** (`{job.get('alert_status') or job.get('state')}`)",
        f"- **Apply URL:** {job.get('apply_url') or '—'}",
        f"- **Event ID:** `{job.get('event_id')}`",
        "",
        "## 2. Matched Skills",
        matched_list,
        "",
        "## 3. Explicit Skill Gaps to Prepare For (Truthfulness Guardrail)",
        "_Do NOT claim unheld tools or certifications on your resume. Prepare concise, honest framing around transferable experience for each gap below:_",
        gaps_list,
        "",
        "## 4. Truthful Resume Summary (Grounded in Local Profile)",
        summary,
        "",
        "## 5. JD-Aligned Resume Highlights (Grounded in Local Resume PDF)",
        bullets_md,
        "",
        "## 6. Tailored Cover Note (Copy-Paste Ready)",
        "```text",
        cover_note,
        "```",
        "",
    ]
    return "\n".join(lines)


def generate_prep_briefs(db_path, out_dir, profile, resume_pdf_path=None):
    """Generate `prep_brief.md` for all shortlisted (`ai_score >= 75`) jobs."""
    resume_text = extract_resume_text(resume_pdf_path)
    resume_bullets = extract_resume_bullets(resume_text)

    with dbm._connect(db_path) as conn:
        rows = conn.execute(
            """SELECT * FROM jobs
               WHERE (alert_status = 'shortlisted' OR (ai_score IS NOT NULL AND ai_score >= 75))
                 AND status NOT IN ('closed')
               ORDER BY ai_score DESC, canonical_key ASC"""
        ).fetchall()

    created = []
    for r in rows:
        job = dict(r)
        folder = os.path.join(out_dir, _safe_folder_name(job["company_slug"], job.get("requisition_id"), job["canonical_key"]))
        os.makedirs(folder, exist_ok=True)
        brief_path = os.path.join(folder, "prep_brief.md")
        with open(brief_path, "w", encoding="utf-8", newline="\n") as f:
            f.write(render_prep_brief(job, profile, resume_bullets))
        created.append(brief_path)
    return created


def mark_job_status(sql_path, db_path, md_path, canonical_key, status, now=None):
    """Update a job's status (`applied` / `closed`) and re-export deterministic SQL + Markdown."""
    now = now or datetime.now(timezone.utc)
    ts = now.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    dbm.load_db_from_sql(sql_path, db_path)
    ok = dbm.update_job_status(db_path, canonical_key, status, applied_at=ts if status == "applied" else None)
    if ok:
        dbm.export_db_to_sql(db_path, sql_path)
        if md_path:
            dbm.export_shortlist_markdown(db_path, md_path)
    return ok


def main(argv=None):
    ap = argparse.ArgumentParser(description="Offline PII-safe application prep & status CLI.")
    ap.add_argument("--sql", default=os.path.join(ROOT, "state_local", "project74.sql"))
    ap.add_argument("--db", default=os.path.join(ROOT, "state_local", "project74.db"))
    ap.add_argument("--md-out", default=os.path.join(ROOT, "state_local", "SHORTLIST_75_PLUS.md"))
    ap.add_argument("--out-dir", default=os.path.join(ROOT, "shortlisted_prep"))
    ap.add_argument("--resume-pdf", default=DEFAULT_RESUME_PDF)
    ap.add_argument("--profile", default=os.path.join(ROOT, "candidate_profile.json"))
    ap.add_argument("--mark-applied", default="", help="canonical_key to mark as applied")
    ap.add_argument("--mark-closed", default="", help="canonical_key to mark as closed")
    args = ap.parse_args(argv)

    if args.mark_applied:
        ok = mark_job_status(args.sql, args.db, args.md_out, args.mark_applied, "applied")
        print(json.dumps({"action": "mark_applied", "canonical_key": args.mark_applied, "updated": ok}))
        return 0 if ok else 1

    if args.mark_closed:
        ok = mark_job_status(args.sql, args.db, args.md_out, args.mark_closed, "closed")
        print(json.dumps({"action": "mark_closed", "canonical_key": args.mark_closed, "updated": ok}))
        return 0 if ok else 1

    dbm.load_db_from_sql(args.sql, args.db)
    profile = sc.load_candidate_profile(args.profile)
    created = generate_prep_briefs(args.db, args.out_dir, profile, args.resume_pdf)
    print(json.dumps({"generated": len(created), "files": created}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
