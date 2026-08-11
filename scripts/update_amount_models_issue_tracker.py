"""Record the Amount Models dependency-scan fix in the canonical tracker."""

from __future__ import annotations

import shutil
from copy import copy
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook
from openpyxl.utils import get_column_letter


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
TRACKER = CODEX_ROOT / "AI_Migration_Issue_Fix_Tracker.xlsx"
BACKUP_DIR = CODEX_ROOT / "path_replacement_backups"
TODAY = datetime(2026, 8, 4)


def headers(sheet):
    return [cell.value for cell in sheet[1]]


def copy_row_style(sheet, source_row: int, target_row: int) -> None:
    for column in range(1, sheet.max_column + 1):
        source = sheet.cell(source_row, column)
        target = sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)
    if source_row in sheet.row_dimensions:
        sheet.row_dimensions[target_row].height = sheet.row_dimensions[source_row].height


def append_mapping(sheet, values: dict) -> int:
    fields = headers(sheet)
    source_row = sheet.max_row
    sheet.append([values.get(field) for field in fields])
    copy_row_style(sheet, source_row, sheet.max_row)
    return sheet.max_row


def upsert(sheet, key: str, values: dict) -> tuple[str, int]:
    fields = headers(sheet)
    columns = {field: index + 1 for index, field in enumerate(fields)}
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, columns[key]).value) == str(values[key]):
            for field in fields:
                sheet.cell(row, columns[field], values.get(field))
            return "updated", row
    return "added", append_mapping(sheet, values)


def append_change_once(sheet, values: list) -> tuple[str, int]:
    for row in range(2, sheet.max_row + 1):
        if sheet.cell(row, 1).value == values[0]:
            return "unchanged", row
    source_row = sheet.max_row
    sheet.append(values)
    copy_row_style(sheet, source_row, sheet.max_row)
    return "added", sheet.max_row


def expand_table(sheet, table_name: str) -> None:
    last_column = get_column_letter(sheet.max_column)
    table = sheet.tables.get(table_name)
    if table is not None:
        table.ref = f"A1:{last_column}{sheet.max_row}"
    sheet.auto_filter.ref = f"A1:{last_column}{sheet.max_row}"


def main() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUP_DIR / (
        f"AI_Migration_Issue_Fix_Tracker_before_Amount_Models_{timestamp}.xlsx"
    )
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)

    issue = {
        "Issue ID": "MIG-ISS-0036",
        "Date Reported": TODAY,
        "Status": "Fix Deployed / Rerun Pending",
        "Severity": "High",
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "Amount_Models_Monitoring",
        "Source Job ID": "907958413087457",
        "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
        "AI-DP Workflow Key": None,
        "Migration Cluster Name": "For_ai_tool_migration",
        "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
        "Component / Step": "Step 2 Databricks export / dependency discovery",
        "Error Summary": (
            "Fresh export aborted with exit code 6 under --strict-deps. The loose "
            "path-literal scanner treated plot image paths, a workspace user root, "
            "and other unverified strings as notebook.run dependencies. Two inferred "
            "targets returned bad_request, so Step 2 stopped before DAG generation."
        ),
        "Root Cause": (
            "The heuristic dependency fallback did not exclude image extensions or "
            "bare /Workspace/Users/<user> directories. Its candidates were stored as "
            "ordinary run_dep nodes, so --strict-deps could not distinguish verified "
            "direct references from speculative loose-scan candidates."
        ),
        "Fix Applied": (
            "Excluded common image/document extensions and workspace-user roots from "
            "loose discovery. Added provenance for heuristic candidates, kept direct "
            "%run/notebook.run references strict, and prevented failed heuristic-only "
            "exports from tripping --strict-deps. Deployed and hash-verified both "
            "patched exporter files in the shared AI_TOOL workspace."
        ),
        "Files Changed": (
            "dbx_export/dependency_resolver.py; dbx_export/__main__.py; "
            "tests/test_dependency_resolver_loose_scan.py; "
            "scripts/deploy_amount_dependency_scan_fix.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/dbx_export/dependency_resolver.py; "
            "/Workspace/testing/param/AI_TOOL/dbx_export/__main__.py"
        ),
        "Validation / Result": (
            "PASS: 33 focused tests, Python compilation, and diff checks. Remote "
            "SHA-256 verification passed: dependency_resolver.py "
            "7a9ee87db0e1efbb82a449bce8490da8876e27e188a1c027ccd7d7b84e69c71a; "
            "__main__.py "
            "596e523280346a1d03b6c0b07518c8be41d614c3ae119ffbaca46799a913540a. "
            "Operational confirmation awaits rerunning runbook Step 2."
        ),
        "Resolution Date": None,
        "Owner": "Param / Codex",
        "Evidence / Reference": (
            "Runbook /Workspace/testing/param/"
            "MIGRATION_RUNBOOK_Amount_Models_Monitoring.ipynb; export report "
            "/Workspace/testing/param/AI_TOOL/reports/dbx_export/"
            "export_dbx_job_907958413087457_2026-08-04T14:22:39Z-563a9605.json; "
            "Codex attachment 0b205b24-e0ae-40df-a86b-c395ed5842ff/pasted-text.txt"
        ),
        "Rollback": (
            "Restore reports/deployment_backups/"
            "dependency_resolver_before_amount_dep_scan_20260804T145036Z.py and "
            "__main___before_amount_dep_scan_20260804T145036Z.py to their matching "
            "AI_TOOL/dbx_export paths."
        ),
        "Notes": (
            "Task notebook export was healthy: 9 task notebooks OK. The failed run "
            "stopped before DAG, data-check, or Pass-2 migration. Runbook uses "
            "FRESH_MIGRATION=True and models=['TENUREV5_RETRAIN', "
            "'EMIAMOUNTV4_RETRAIN']."
        ),
        "Last Updated": TODAY,
        "Git PR Required": "Yes",
        "Git PR Status": (
            "Ready to raise - two-file patch verified; not committed or pushed"
        ),
    }
    issue_result = upsert(workbook["Issues_Fixes"], "Issue ID", issue)

    job = {
        "Source Platform": "Databricks",
        "Source Job Name": "Amount_Models_Monitoring",
        "Source Job ID": "907958413087457",
        "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
        "AI-DP Workflow Key": None,
        "Migration Cluster Name": "For_ai_tool_migration",
        "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
        "Migrated Job Cluster Name": "ai_tool_Monitoring_cluster",
        "Migrated Job Cluster Key": None,
        "Runbook": (
            "/Workspace/testing/param/"
            "MIGRATION_RUNBOOK_Amount_Models_Monitoring.ipynb"
        ),
        "Manifest / Report Location": (
            "/Workspace/testing/param/AI_TOOL/reports/dbx_export/"
            "export_dbx_job_907958413087457_2026-08-04T14:22:39Z-563a9605.json; "
            "/Workspace/testing/param/AI_TOOL/reports/"
            "dbx_job_907958413087457_manifest.json (pending Step 3)"
        ),
        "Notes": (
            "Step 2 dependency-scan fix deployed and verified; fresh export rerun "
            "pending. Source workflow contains 9 task notebooks and one child job."
        ),
        "Last Updated": TODAY,
    }
    job_result = upsert(workbook["Job_Reference"], "Source Job ID", job)

    change_result = append_change_once(
        workbook["Tracker_Change_Log"],
        [
            "TRK-20260804-003",
            TODAY,
            "Deployed strict dependency provenance fix for Amount Models export",
            "MIG-ISS-0036",
            "Param / Codex",
            (
                "Filtered image and workspace-root false positives, made loose-scan "
                "failures non-blocking under --strict-deps, added regression tests, "
                "and deployed two hash-verified exporter files. Step 2 rerun pending."
            ),
        ],
    )

    expand_table(workbook["Issues_Fixes"], "IssuesFixesTable")
    expand_table(workbook["Job_Reference"], "JobReferenceTable")
    expand_table(workbook["Tracker_Change_Log"], "TrackerChangeLogTable")
    workbook.save(TRACKER)

    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE={issue_result}")
    print(f"JOB_REFERENCE={job_result}")
    print(f"CHANGE={change_result}")


if __name__ == "__main__":
    main()
