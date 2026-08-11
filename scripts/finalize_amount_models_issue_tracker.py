"""Finalize MIG-ISS-0036 after the successful Amount Models Step 2 rerun."""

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


def columns(sheet):
    return {cell.value: index + 1 for index, cell in enumerate(sheet[1])}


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


def expand_table(sheet, table_name: str) -> None:
    last_column = get_column_letter(sheet.max_column)
    table = sheet.tables.get(table_name)
    if table is not None:
        table.ref = f"A1:{last_column}{sheet.max_row}"
    sheet.auto_filter.ref = f"A1:{last_column}{sheet.max_row}"


def find_row(sheet, field: str, value: str) -> int:
    column = columns(sheet)[field]
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, column).value) == value:
            return row
    raise RuntimeError(f"Could not find {field}={value!r} in {sheet.title}")


def main() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUP_DIR / (
        f"AI_Migration_Issue_Fix_Tracker_before_Amount_Models_resolution_"
        f"{timestamp}.xlsx"
    )
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)

    issues = workbook["Issues_Fixes"]
    issue_row = find_row(issues, "Issue ID", "MIG-ISS-0036")
    issue_columns = columns(issues)
    issue_updates = {
        "Status": "Resolved",
        "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
        "Validation / Result": (
            "PASS: Step 2 rerun completed with exit code 0. Exported and validated "
            "21/22 discovered notebook objects, including all 9 task notebooks; "
            "uploaded 2 files; created 2 workflows; installed required cluster "
            "libraries; and created ai_tool_Amount_Models_Monitoring with key "
            "aeb39c59-e848-4b07-9766-c39bc7f6a7e5. The sole failed heuristic target, "
            "/Users/ishit.manojkumar@navi.com/EMIV4_RETRAIN_PIPELINE, was verified in "
            "Model_Monitoring_Base_Prep cell 51 to be an MLflow experiment name, not "
            "a notebook dependency. Focused regression tests: 33 passed."
        ),
        "Resolution Date": TODAY,
        "Evidence / Reference": (
            "/Workspace/testing/param/AI_TOOL/reports/dbx_export/"
            "export_dbx_job_907958413087457_2026-08-04T14:56:31Z-99d91360.json; "
            "Codex attachment 479781af-91b1-4c2c-af90-caac69a1a470/pasted-text.txt; "
            "exported Model_Monitoring_Base_Prep.ipynb cell 51"
        ),
        "Notes": (
            "Step 2 is complete. Workflow schedule was intentionally created PAUSED. "
            "Proceed to Step 3 DAG generation. The selected models remain "
            "TENUREV5_RETRAIN and EMIAMOUNTV4_RETRAIN."
        ),
        "Last Updated": TODAY,
    }
    for field, value in issue_updates.items():
        issues.cell(issue_row, issue_columns[field], value)

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_columns = columns(jobs)
    job_updates = {
        "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
        "Migrated Job Cluster Key": "0a71dfb5-3bcc-4abf-ad7d-d7bb2f7ae2c5",
        "Manifest / Report Location": (
            "/Workspace/testing/param/AI_TOOL/reports/dbx_export/"
            "export_dbx_job_907958413087457_2026-08-04T14:56:31Z-99d91360.json; "
            "/Workspace/testing/param/AI_TOOL/reports/"
            "dbx_job_907958413087457_manifest.json (pending Step 3)"
        ),
        "Notes": (
            "Step 2 completed successfully with exit code 0. Primary workflow and "
            "Monitoring cluster created; schedule forced PAUSED. Proceed to Step 3."
        ),
        "Last Updated": TODAY,
    }
    for field, value in job_updates.items():
        jobs.cell(job_row, job_columns[field], value)

    changes = workbook["Tracker_Change_Log"]
    change_id = "TRK-20260804-004"
    change_row = None
    for row in range(2, changes.max_row + 1):
        if changes.cell(row, 1).value == change_id:
            change_row = row
            break
    if change_row is None:
        source_row = changes.max_row
        changes.append(
            [
                change_id,
                TODAY,
                "Confirmed Amount Models Step 2 export and resolved dependency issue",
                "MIG-ISS-0036",
                "Param / Codex",
                (
                    "The patched exporter completed with exit code 0, created the "
                    "primary and child workflows, and confirmed the remaining failed "
                    "heuristic path was an MLflow experiment rather than a notebook."
                ),
            ]
        )
        copy_row_style(changes, source_row, changes.max_row)
        change_row = changes.max_row

    expand_table(issues, "IssuesFixesTable")
    expand_table(jobs, "JobReferenceTable")
    expand_table(changes, "TrackerChangeLogTable")
    workbook.save(TRACKER)

    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROW={issue_row}")
    print(f"JOB_ROW={job_row}")
    print(f"CHANGE_ROW={change_row}")


if __name__ == "__main__":
    main()
