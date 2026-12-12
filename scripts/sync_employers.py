"""One-command Excel -> project74.sql employer sync utility.

Reads `Project_74_India_Employer_Master_v2_Expanded.xlsx`, imports any newly added rows
into `project74.sql` without overwriting existing verified ATS configs or active statuses,
and optionally runs a discovery sweep on newly imported rows.
"""
import argparse
import json
import os
import sys

import openpyxl

from scripts import db_manager as dbm
from scripts import discover_ats as da
from scripts import import_employers as ie


def _parse_excel_rows(excel_path):
    wb = openpyxl.load_workbook(excel_path, read_only=True, data_only=True)
    ws = wb["Expanded Employer Master"] if "Expanded Employer Master" in wb.sheetnames else wb.active
    rows = list(ws.iter_rows(values_only=True))
    wb.close()
    out = []
    for r in rows[1:]:
        if not r or not r[0]:
            continue
        name = str(r[0]).strip()
        slug = ie.slugify(name)
        careers_url = str(r[5]).strip() if len(r) > 5 and r[5] else None
        ats_col = str(r[6]).strip() if len(r) > 6 and r[6] else ""
        ats_ev = str(r[7]).strip() if len(r) > 7 and r[7] else ""
        plat = ie.classify_ats(careers_url, ats_col, ats_ev)
        emp_type = str(r[1]).strip() if len(r) > 1 and r[1] else ""
        industry = str(r[2]).strip() if len(r) > 2 and r[2] else ""
        notes = " | ".join(x for x in (emp_type, industry) if x) or None
        out.append({
            "company_slug": slug,
            "company_name": name,
            "careers_url": careers_url,
            "ats_platform": plat,
            "notes": notes,
        })
    return out


def sync_from_excel(excel_path, sql_path, db_path, md_path=None, run_sweep=False):
    """Import new rows from Excel into SQLite (preserving existing verified configs)."""
    dbm.load_db_from_sql(sql_path, db_path)
    with dbm._connect(db_path) as conn:
        existing_slugs = {
            r[0] for r in conn.execute("SELECT company_slug FROM employers").fetchall()
        }

    rows = _parse_excel_rows(excel_path)
    added = []
    skipped = 0
    for row in rows:
        slug = row["company_slug"]
        if slug in existing_slugs:
            skipped += 1
            continue
        url = (row.get("careers_url") or "").strip() or None
        plat = row.get("ats_platform") or "unsupported"
        cov = "ATS_IDENTIFIED" if plat != "unsupported" else ("URL_FOUND" if url else "UNCOVERED")
        dbm.upsert_employer(db_path, {
            "company_slug": slug,
            "company_name": row["company_name"],
            "ats_platform": plat,
            "careers_url": url,
            "connector_config_json": None,
            "is_active": 0,
            "stage_status": "staged_for_scoring" if plat != "unsupported" else "unsupported_ats",
            "scan_batch": "B",
            "coverage_status": cov,
            "priority_tier": "C",
            "notes": row.get("notes"),
        })
        existing_slugs.add(slug)
        added.append(slug)

    sweep_stats = None
    if run_sweep and added:
        sweep_stats = da.sweep_320_employers(db_path, max_workers=8)

    dbm.export_db_to_sql(db_path, sql_path)
    if md_path:
        dbm.export_shortlist_markdown(db_path, md_path)

    return {
        "excel_rows": len(rows),
        "newly_added": len(added),
        "added_slugs": added,
        "already_present": skipped,
        "sweep_stats": sweep_stats,
    }


def main(argv=None):
    ap = argparse.ArgumentParser(description="Sync new rows from Excel master workbook into project74.sql.")
    ap.add_argument("--excel", default=os.environ.get("EMPLOYER_MASTER_XLSX", ""), help="Path to Excel master workbook")
    ap.add_argument("--sql", default="state_local/project74.sql")
    ap.add_argument("--db", default="state_local/project74.db")
    ap.add_argument("--md-out", default="state_local/SHORTLIST_75_PLUS.md")
    ap.add_argument("--sweep", action="store_true", help="Run ATS discovery sweep on newly added employers")
    args = ap.parse_args(argv)

    if not args.excel or not os.path.exists(args.excel):
        print("Error: --excel path (or EMPLOYER_MASTER_XLSX env var) is required and must exist.", file=sys.stderr)
        return 1

    res = sync_from_excel(args.excel, args.sql, args.db, md_path=args.md_out, run_sweep=args.sweep)
    print(json.dumps(res, indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
