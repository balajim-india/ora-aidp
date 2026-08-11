"""Record the deterministic Glue SparkSession conversion fix."""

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
ISSUE_ID = "MIG-ISS-0069"
CHANGE_ID = "TRK-20260807-005"
ENGINE_SHA = "32d36d517ac8f0d1d6372e3e80cc0ce2e83c7e090361102fd81a49262a961f5c"
COMPAT_SHA = "2eea568c92bfc36b120603aee956918e8991728c513b40212a53f92fa21ea2f1"
ENGINE_BACKUP = "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.before_glue_spark_session_20260807T115354Z.py"
COMPAT_BACKUP = "/Workspace/testing/param/AI_TOOL/aidp_compat/glue_compat.before_glue_spark_session_20260807T115354Z.py"


def columns(sheet):
    return {cell.value: index + 1 for index, cell in enumerate(sheet[1])}


def copy_style(sheet, source_row, target_row):
    for column in range(1, sheet.max_column + 1):
        source = sheet.cell(source_row, column)
        target = sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)


def upsert(sheet, key_field, values):
    mapping = columns(sheet)
    row = next((index for index in range(2, sheet.max_row + 1)
                if str(sheet.cell(index, mapping[key_field]).value)
                == str(values[key_field])), None)
    if row is None:
        source_row = sheet.max_row
        sheet.append([None] * sheet.max_column)
        row = sheet.max_row
        copy_style(sheet, source_row, row)
    for field, value in values.items():
        sheet.cell(row, mapping[field], value)
    return row


def find_row(sheet, field, value):
    mapping = columns(sheet)
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, mapping[field]).value) == str(value):
            return row
    raise RuntimeError(f"Missing {field}={value}")


def expand(sheet):
    ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"
    for table in sheet.tables.values():
        table.ref = ref
    sheet.auto_filter.ref = ref


def main():
    BACKUPS.mkdir(parents=True, exist_ok=True)
    backup = BACKUPS / (
        "AI_Migration_Issue_Fix_Tracker_before_MIG-ISS-0069_"
        + NOW.strftime("%Y%m%dT%H%M%S") + ".xlsx"
    )
    shutil.copy2(TRACKER, backup)
    workbook = load_workbook(TRACKER)

    issues = workbook["Issues_Fixes"]
    issue_row = upsert(issues, "Issue ID", {
        "Issue ID": ISSUE_ID,
        "Date Reported": NOW,
        "Status": "Resolved - fresh conversion/rerun required",
        "Severity": "High",
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "Amount_Models_Monitoring",
        "Source Job ID": "907958413087457",
        "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
        "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
        "Migration Cluster Name": "ai_tool_Monitoring_cluster",
        "Migration Cluster Key": "0a71dfb5-3bcc-4abf-ad7d-d7bb2f7ae2c5",
        "Component / Step": "Glue-location compatibility / code-only conversion",
        "Error Summary": (
            "get_glue_table_s3_location failed with RuntimeError: No active "
            "SparkSession while resolving corp_analytics.pl_uw_fct_tbl."
        ),
        "Root Cause": (
            "The compatibility shim relied only on thread-local "
            "SparkSession.getActiveSession(). AIDP command execution can expose a valid "
            "notebook-global spark object while the thread-local active session is None. "
            "Code-only conversion did not execute the cell and therefore could not "
            "discover this runtime mismatch."
        ),
        "Fix Applied": (
            "Added a deterministic AST rewrite that passes spark=spark to direct or "
            "qualified aidp_compat Glue-location calls when no session is already "
            "supplied. The rule is idempotent, preserves database/table arguments, "
            "skips *args/**kwargs and customer-defined same-name helpers. Added a "
            "compatibility fallback from active to default SparkSession."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; aidp_compat/glue_compat.py; "
            "tests/test_glue_location_spark_session_rewrite.py; tests/test_new_features.py; "
            "scripts/deploy_glue_spark_session_fix.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; "
            "/Workspace/testing/param/AI_TOOL/aidp_compat/glue_compat.py"
        ),
        "Validation / Result": (
            f"PASS: 11 focused tests. Engine SHA-256 {ENGINE_SHA}; compatibility "
            f"source SHA-256 {COMPAT_SHA}; remote bytes verified. Exact reported "
            "three-call cell shape gains spark=spark on every call and remains "
            "idempotent. Existing converted notebook was not modified."
        ),
        "Resolution Date": NOW,
        "Owner": "Param / Codex",
        "Evidence / Reference": (
            "opc-request-id csid9233ed014b38898bf5783872241b/"
            "5d6cf829e87d495390319ffbf088448d/E5EB685160FC490AA29D7DEDCD8FAA50; "
            "command 35d0b41e-98a2-48b5-ad80-64e45daa3b30."
        ),
        "Rollback": f"Restore {ENGINE_BACKUP} and {COMPAT_BACKUP}.",
        "Notes": (
            "Mechanical session binding only. No tables, paths, filters, dates, joins, "
            "datasets, or downstream path-return semantics changed."
        ),
        "Last Updated": NOW,
        "Git PR Required": "Yes",
        "Git PR Status": "Not raised - local commit deferred until all tasks finish",
    })

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_columns = columns(jobs)
    notes = str(jobs.cell(job_row, job_columns["Notes"]).value or "").rstrip()
    if ISSUE_ID not in notes:
        notes += (
            " Deterministic Glue SparkSession binding MIG-ISS-0069 is deployed; "
            "fresh conversion or explicit rerun is required for existing artifacts."
        )
        jobs.cell(job_row, job_columns["Notes"], notes)
    jobs.cell(job_row, job_columns["Last Updated"], NOW)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": CHANGE_ID,
        "Date": NOW,
        "Action": "Added deterministic SparkSession binding for Glue-location shim",
        "Issue ID": ISSUE_ID,
        "Changed By": "Param / Codex",
        "Details": (
            "Deployed an AST-scoped spark=spark call rewrite and default-session shim "
            "fallback with verified backups and SHA-256 checks; 11 focused tests passed."
        ),
    })

    for sheet in (issues, jobs, changes):
        expand(sheet)
    workbook.save(TRACKER)

    verified = load_workbook(TRACKER, read_only=True)
    if find_row(verified["Issues_Fixes"], "Issue ID", ISSUE_ID) != issue_row:
        raise RuntimeError("Tracker verification failed")
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROW={issue_row}")
    print(f"CHANGE_ROW={change_row}")
    print("VERIFIED=true")


if __name__ == "__main__":
    main()
