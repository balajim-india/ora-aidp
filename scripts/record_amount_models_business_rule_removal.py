"""Correct the tracker after removing business-logic rewrites from the engine."""

from __future__ import annotations

import shutil
from copy import copy
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook
from openpyxl.utils import get_column_letter


ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
TRACKER = ROOT / "AI_Migration_Issue_Fix_Tracker.xlsx"
BACKUPS = ROOT / "path_replacement_backups"
NOW = datetime.now()
REMOTE = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py"
REMOTE_SHA = "e3a5714a42b56d4b765fc128ad0938fe75093adcae11c1f0ce4324543c70a64d"
ROLLBACK = (
    "/Workspace/testing/param/AI_TOOL/scripts/"
    "job_migrate.before_business_rule_removal_20260807T063624Z.py"
)


def columns(sheet):
    return {cell.value: index + 1 for index, cell in enumerate(sheet[1])}


def find_row(sheet, field, value):
    mapping = columns(sheet)
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, mapping[field]).value) == str(value):
            return row
    raise RuntimeError(f"Missing {field}={value}")


def copy_style(sheet, source_row, target_row):
    for column in range(1, sheet.max_column + 1):
        source = sheet.cell(source_row, column)
        target = sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)


def upsert(sheet, key, values):
    mapping = columns(sheet)
    row = next(
        (r for r in range(2, sheet.max_row + 1)
         if str(sheet.cell(r, mapping[key]).value) == str(values[key])),
        None,
    )
    if row is None:
        source_row = sheet.max_row
        sheet.append([None] * sheet.max_column)
        row = sheet.max_row
        copy_style(sheet, source_row, row)
    for field, value in values.items():
        sheet.cell(row, mapping[field], value)
    return row


def expand(sheet):
    ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"
    for table in sheet.tables.values():
        table.ref = ref
    sheet.auto_filter.ref = ref


def main():
    BACKUPS.mkdir(parents=True, exist_ok=True)
    stamp = NOW.strftime("%Y%m%dT%H%M%S")
    backup = BACKUPS / f"AI_Migration_Issue_Fix_Tracker_before_business_rule_removal_{stamp}.xlsx"
    shutil.copy2(TRACKER, backup)
    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]
    mapping = columns(issues)

    business_notes = {
        "MIG-ISS-0063": "The dsproxy date filter remains a documented workload patch only; it is not invoked by the shared conversion engine.",
        "MIG-ISS-0064": "The cutoff correction remains a documented workload patch only; the engine preserves source cutoff values.",
        "MIG-ISS-0065": "Observed-date PSI/current-date CSI changes remain documented workload patches only; the engine preserves source date logic.",
    }
    rows = []
    for issue_id, note in business_notes.items():
        row = find_row(issues, "Issue ID", issue_id)
        rows.append(row)
        issues.cell(row, mapping["Fix Applied"], note)
        issues.cell(
            row,
            mapping["Files Changed"],
            "Standalone apply_* workload patch retained for audit; no shared-engine business rewrite",
        )
        issues.cell(row, mapping["Deployed Path"], "Not deployed as a shared engine rule")
        issues.cell(
            row,
            mapping["Validation / Result"],
            "PASS: business-logic preservation tests prove the shared fresh-conversion "
            "pipeline leaves this source pattern unchanged.",
        )
        issues.cell(row, mapping["Rollback"], "Not applicable to shared engine")
        issues.cell(row, mapping["Last Updated"], NOW)

    csi_row = find_row(issues, "Issue ID", "MIG-ISS-0066")
    rows.append(csi_row)
    issues.cell(
        csi_row,
        mapping["Fix Applied"],
        "Retained only the AST-guarded pandas-2 CSI_calc compatibility rewrite; it "
        "does not change filters, cutoffs, joins, or date selection.",
    )
    issues.cell(
        csi_row,
        mapping["Files Changed"],
        "scripts/job_migrate.py; tests/test_amount_models_deterministic_fixes.py; "
        "scripts/deploy_amount_models_compatibility_only.py",
    )
    issues.cell(csi_row, mapping["Deployed Path"], REMOTE)
    issues.cell(
        csi_row,
        mapping["Validation / Result"],
        f"PASS: 48 focused tests; remote SHA-256 verified {REMOTE_SHA}. All four "
        "business-rule markers are absent and CSI compatibility is retained.",
    )
    issues.cell(csi_row, mapping["Rollback"], f"Restore {ROLLBACK}.")
    issues.cell(csi_row, mapping["Last Updated"], NOW)

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_mapping = columns(jobs)
    jobs.cell(
        job_row,
        job_mapping["Notes"],
        "Shared fresh-conversion engine preserves Amount Models filters, cutoffs, "
        "joins, and date-selection logic. Business rewrites were removed. Only "
        "mechanical compatibility fixes, including pandas-2 CSI_calc, remain. "
        "Slack notification parity remains a separate approval decision.",
    )
    jobs.cell(job_row, job_mapping["Last Updated"], NOW)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": "TRK-20260807-003",
        "Date": NOW,
        "Action": "Removed Amount Models business-logic rewrites from shared engine",
        "Issue ID": "MIG-ISS-0063; MIG-ISS-0064; MIG-ISS-0065; MIG-ISS-0066",
        "Changed By": "Param / Codex",
        "Details": "Removed dsproxy filtering, cutoff replacement, observed PSI-date selection, and latest-date CSI selection. Retained only pandas-2 CSI compatibility. Remote and local backups verified; 48 focused tests passed.",
    })
    for sheet in (issues, jobs, changes):
        expand(sheet)
    workbook.save(TRACKER)
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROWS={rows}")
    print(f"JOB_ROW={job_row}")
    print(f"CHANGE_ROW={change_row}")


if __name__ == "__main__":
    main()
