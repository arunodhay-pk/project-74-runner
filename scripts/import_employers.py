"""Import 320-company Excel workbook & migrate existing JSON state into SQLite (`project74.sql`)."""
import argparse
import json
import os
import re
import sys

import openpyxl

from scripts import db_manager as dbm

SUPPORTED_ATS = {"workday", "greenhouse", "lever", "oracle_cloud"}

# Canonical slugs for the 4 active pilot employers so workbook rows match pilot_employers.json & seen_jobs.json
PILOT_NAME_ALIASES = {
    "accenture": "accenture",
    "fractal analytics": "fractal",
    "fractal": "fractal",
    "genpact": "genpact",
    "jpmorganchase": "jpmorganchase",
    "jpmorgan chase": "jpmorganchase",
}


def slugify(name):
    low = re.sub(r"\s+", " ", (name or "").strip()).lower()
    if low in PILOT_NAME_ALIASES:
        return PILOT_NAME_ALIASES[low]
    slug = re.sub(r"[^a-z0-9]+", "_", low).strip("_")
    return slug or "unknown"


def classify_ats(careers_url, ats_col="", ats_evidence=""):
    """Classify an employer's ATS platform from URL, ATS column, and ATS evidence."""
    blob = " ".join(str(x or "") for x in (careers_url, ats_col, ats_evidence)).lower()
    if "myworkdayjobs.com" in blob or re.search(r"\bworkday\b", blob):
        return "workday"
    if "greenhouse.io" in blob or re.search(r"\bgreenhouse\b", blob):
        return "greenhouse"
    if "lever.co" in blob or re.search(r"\blever\b", blob):
        return "lever"
    if "oraclecloud.com" in blob or re.search(r"\boracle\s*(recruiting|cloud)\b", blob):
        return "oracle_cloud"
    return "unsupported"


def _normalize_platform(plat):
    return "oracle_cloud" if plat == "oracle_rc" else plat


def import_workbook(xlsx_path, db_path, pilot_config_path=None):
    """Parse Excel workbook, classify ATS, and upsert all employers into SQLite."""
    dbm.init_db(db_path)
    pilots = {}
    if pilot_config_path and os.path.exists(pilot_config_path):
        with open(pilot_config_path, encoding="utf-8") as f:
            for e in json.load(f).get("employers", []):
                pilots[e["company_slug"]] = e

    wb = openpyxl.load_workbook(xlsx_path, read_only=True, data_only=True)
    ws = wb["Expanded Employer Master"] if "Expanded Employer Master" in wb.sheetnames else wb.active
    rows = list(ws.iter_rows(values_only=True))
    wb.close()

    counts = {"total": 0, "active_pilot": 0, "staged_for_scoring": 0, "unsupported_ats": 0}
    seen_slugs = set()

    for r in rows[1:]:
        if not r or not r[0]:
            continue
        name = str(r[0]).strip()
        slug = slugify(name)
        if slug in seen_slugs:
            idx = 2
            while f"{slug}_{idx}" in seen_slugs:
                idx += 1
            slug = f"{slug}_{idx}"
        seen_slugs.add(slug)

        emp_type = str(r[1]).strip() if len(r) > 1 and r[1] else ""
        industry = str(r[2]).strip() if len(r) > 2 and r[2] else ""
        careers_url = str(r[5]).strip() if len(r) > 5 and r[5] else None
        ats_col = str(r[6]).strip() if len(r) > 6 and r[6] else ""
        ats_evidence = str(r[7]).strip() if len(r) > 7 and r[7] else ""
        ver_status = str(r[10]).strip() if len(r) > 10 and r[10] else ""
        extra_note = str(r[12]).strip() if len(r) > 12 and r[12] else ""

        if slug in pilots:
            p = pilots[slug]
            ats = _normalize_platform(p["platform"])
            is_active = 1
            stage_status = "active_pilot"
            careers_url = p.get("verified_careers_url") or careers_url
            cfg = p
        else:
            ats = classify_ats(careers_url, ats_col, ats_evidence)
            is_active = 0
            stage_status = "staged_for_scoring" if ats in SUPPORTED_ATS else "unsupported_ats"
            cfg = None

        notes = " | ".join(x for x in (emp_type, industry, ver_status, extra_note) if x) or None
        dbm.upsert_employer(db_path, {
            "company_slug": slug,
            "company_name": name,
            "ats_platform": ats,
            "careers_url": careers_url,
            "connector_config_json": cfg,
            "is_active": is_active,
            "stage_status": stage_status,
            "notes": notes,
        })
        counts["total"] += 1
        counts[stage_status] += 1

    # Ensure all active pilots exist even if absent from workbook
    for slug, p in pilots.items():
        if slug not in seen_slugs:
            dbm.upsert_employer(db_path, {
                "company_slug": slug,
                "company_name": p.get("name", slug),
                "ats_platform": _normalize_platform(p["platform"]),
                "careers_url": p.get("verified_careers_url"),
                "connector_config_json": p,
                "is_active": 1,
                "stage_status": "active_pilot",
                "notes": "Seeded from pilot_employers.json",
            })
            counts["total"] += 1
            counts["active_pilot"] += 1

    return counts


def main(argv=None):
    ap = argparse.ArgumentParser(description="Import employers workbook & migrate JSON state into SQLite.")
    ap.add_argument("--xlsx", required=True, help="Path to private employer master .xlsx (never committed)")
    ap.add_argument("--pilot-config", default="config/pilot_employers.json")
    ap.add_argument("--seen-json", default="")
    ap.add_argument("--health-json", default="")
    ap.add_argument("--db", default="state_local/project74.db")
    ap.add_argument("--sql-out", default="state_local/project74.sql")
    ap.add_argument("--md-out", default="state_local/SHORTLIST_75_PLUS.md")
    args = ap.parse_args(argv)

    counts = import_workbook(args.xlsx, args.db, args.pilot_config)
    migrated = 0
    if args.seen_json and os.path.exists(args.seen_json):
        with open(args.seen_json, encoding="utf-8") as f:
            seen_data = json.load(f)
        health_data = None
        if args.health_json and os.path.exists(args.health_json):
            with open(args.health_json, encoding="utf-8") as f:
                health_data = json.load(f)
        dbm.migrate_json_state(args.db, seen_data, health_data, run_id="stage_a_migration")
        migrated = len(seen_data.get("jobs", {}))

    dbm.export_db_to_sql(args.db, args.sql_out)
    dbm.export_shortlist_markdown(args.db, args.md_out)
    print(json.dumps({"employers": counts, "jobs_migrated": migrated}, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
