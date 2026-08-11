"""Record the gated Amount Models Base Prep migration and reusable fixes."""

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
TODAY = datetime(2026, 8, 6)


def columns(sheet):
    return {cell.value: index + 1 for index, cell in enumerate(sheet[1])}


def copy_style(sheet, source_row, target_row):
    for column in range(1, sheet.max_column + 1):
        source, target = sheet.cell(source_row, column), sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)


def upsert(sheet, key_field, values):
    mapping = columns(sheet)
    row = next((r for r in range(2, sheet.max_row + 1)
                if str(sheet.cell(r, mapping[key_field]).value) == str(values[key_field])), None)
    if row is None:
        source_row = sheet.max_row
        sheet.append([None] * sheet.max_column)
        row = sheet.max_row
        copy_style(sheet, source_row, row)
    for field, value in values.items():
        sheet.cell(row, mapping[field], value)
    return row


def find_row(sheet, field, value):
    column = columns(sheet)[field]
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, column).value) == str(value):
            return row
    raise RuntimeError(f"Could not find {field}={value!r}")


def expand(sheet):
    ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"
    for table in sheet.tables.values():
        table.ref = ref
    sheet.auto_filter.ref = ref


COMMON = {
    "Date Reported": TODAY,
    "Status": "Resolved",
    "Environment": "AIDP ap-mumbai-1",
    "Source Platform": "Databricks",
    "Source Job Name": "Amount_Models_Monitoring",
    "Source Job ID": "907958413087457",
    "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
    "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
    "Migration Cluster Name": "ai_tool_Monitoring_cluster",
    "Migration Cluster Key": "0a71dfb5-3bcc-4abf-ad7d-d7bb2f7ae2c5",
    "Resolution Date": TODAY,
    "Owner": "Param / Codex",
    "Last Updated": TODAY,
    "Git PR Required": "Yes",
    "Git PR Status": "Not created",
}


def main():
    BACKUPS.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUPS / f"AI_Migration_Issue_Fix_Tracker_before_gated_base_prep_{stamp}.xlsx"
    shutil.copy2(TRACKER, backup)
    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]

    issue_61 = upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0061",
        "Severity": "High",
        "Component / Step": "Gated task migration / workflow promotion",
        "Error Summary": "Amount_Models_Monitoring_Base_Prep passed all 70 executable cells, but the scoped launcher exited 1 because seven intentionally excluded tasks were counted as incomplete workflow promotion failures.",
        "Root Cause": "Whole-workflow path promotion ran after --only-tasks and interpreted deliberately skipped tasks as BLOCKED_INCOMPLETE, adding one task-level error despite the selected task being PASS.",
        "Fix Applied": "Scoped runs now return workflow promotion status DEFERRED_SCOPED, do not mutate the workflow, and do not count intentionally unselected tasks as migration errors. Full workflow promotion remains gated on an unscoped all-task PASS.",
        "Files Changed": "scripts/job_migrate.py; tests/test_workflow_repoint.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": "PASS: confirmation run 939afb2a-ed24-459f-9792-f72f1d98b9bd ended SUCCESS with 70 OK, 0 failed, 2 fixed; JOB_REPORT shows Base Prep PASS and Workflow Promotion DEFERRED_SCOPED. Workflow-repoint regression suite passed.",
        "Evidence / Reference": "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/JOB_REPORT.md; reports/ai_tool_Amount_Models_Monitoring/GATED_TASK_STATE.json; run 939afb2a-ed24-459f-9792-f72f1d98b9bd",
        "Rollback": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.before_scoped_task_20260806T134706Z.py",
        "Notes": "Only Amount_Models_Monitoring_Base_Prep was selected; no later task was promoted or executed.",
    })

    issue_62 = upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0062",
        "Severity": "Medium",
        "Component / Step": "Deterministic Spark display rewrite",
        "Error Summary": "Bare df.display() calls in Base Prep cells 20 and 21 were not converted before execution and consumed an AI repair attempt on each clean run.",
        "Root Cause": "The AST rewrite recognized proven Spark method chains but deliberately left bare variables ambiguous, even though the canonical Navi variable name df is safe to render as display(df) for both Spark and pandas DataFrames.",
        "Fix Applied": "Extended the deterministic rewrite for the exact canonical variable df, including calls nested in branches, while leaving pandas_df, Plotly, PIL, and other ambiguous object names unchanged.",
        "Files Changed": "scripts/job_migrate.py; tests/test_navi_manual_improvements.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": "35 focused display and workflow-promotion tests passed. Remote deployment was SHA-256 verified as d3ae53f867598de507800a2c747cc08b98b4f6c18ae57a581b43a658b7b0211e.",
        "Evidence / Reference": "Base Prep cells 20/21; tests/test_navi_manual_improvements.py; run 939afb2a-ed24-459f-9792-f72f1d98b9bd",
        "Rollback": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.before_scoped_task_20260806T142654Z.py",
        "Notes": "Compatibility-only rewrite; business logic and validation thresholds are unchanged.",
    })

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    mapping = columns(jobs)
    jobs.cell(job_row, mapping["Notes"], "Gated task 1 Amount_Models_Monitoring_Base_Prep is READY_FOR_APPROVAL. Run 939afb2a-ed24-459f-9792-f72f1d98b9bd: SUCCESS, 70 OK, 0 failed, 2 fixed. Semantic source-vs-migrated review: CLEAN, no Blockers or Important findings. Await explicit approval before EMIOFFBOOKV1_Monitoring.")
    jobs.cell(job_row, mapping["Last Updated"], TODAY)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": "TRK-20260806-003",
        "Date": TODAY,
        "Action": "Completed gated Amount Models Base Prep migration",
        "Issue ID": "MIG-ISS-0061; MIG-ISS-0062",
        "Changed By": "Param / Codex",
        "Details": "Migrated and twice clean-session validated task 1 only; fixed scoped promotion exit semantics and canonical df.display conversion; completed semantic review and stopped before task 2 pending approval.",
    })

    for sheet in (issues, jobs, changes):
        expand(sheet)
    workbook.save(TRACKER)
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROWS={issue_61},{issue_62}")
    print(f"JOB_ROW={job_row}")
    print(f"CHANGE_ROW={change_row}")


if __name__ == "__main__":
    main()
