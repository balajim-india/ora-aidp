"""Record EMIOFFBOOKV1 gated migration fixes and review evidence."""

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
TODAY = datetime.now()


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
    row = next(
        (
            r
            for r in range(2, sheet.max_row + 1)
            if str(sheet.cell(r, mapping[key_field]).value)
            == str(values[key_field])
        ),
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


COMMON = {
    "Date Reported": TODAY,
    "Environment": "AIDP ap-mumbai-1",
    "Source Platform": "Databricks",
    "Source Job Name": "Amount_Models_Monitoring",
    "Source Job ID": "907958413087457",
    "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
    "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
    "Migration Cluster Name": "ai_tool_Monitoring_cluster",
    "Migration Cluster Key": "0a71dfb5-3bcc-4abf-ad7d-d7bb2f7ae2c5",
    "Owner": "Param / Codex",
    "Last Updated": TODAY,
    "Git PR Required": "Yes",
    "Git PR Status": "Not created",
}


def resolved(**values):
    return {**COMMON, "Status": "Resolved", "Resolution Date": TODAY, **values}


def main():
    BACKUPS.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUPS / f"AI_Migration_Issue_Fix_Tracker_before_emioffbookv1_{stamp}.xlsx"
    shutil.copy2(TRACKER, backup)
    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]

    rows = []
    rows.append(upsert(issues, "Issue ID", resolved(
        **{
            "Issue ID": "MIG-ISS-0063",
            "Severity": "High",
            "Component / Step": "Amount Models Base Prep prerequisite data",
            "Error Summary": "Task 2 prerequisite tables were empty after an unbounded ds-proxy materialization exhausted the executor during validation.",
            "Root Cause": "The Base Prep workload read all ds-proxy partitions although the selected monitoring window contained only 2026-04-01.",
            "Fix Applied": "Added a workload-specific dynamic partition-date filter derived from date_list; no generic business-filter suppression rule was added.",
            "Files Changed": "scripts/apply_amount_models_dsproxy_date_filter.py",
            "Deployed Path": "/Workspace/ai_tool_exported/.../Model_Monitoring_Base_Prep.ipynb; /Workspace/ai_tool_migrated/.../Model_Monitoring_Base_Prep.ipynb",
            "Validation / Result": "PASS run cb1b9495-1b02-4ea3-bed0-d57d8197501e: 70 OK, 0 failed. EMIOFFBOOKV1_RETRAIN and both prerequisite joins each contained 9,515 rows.",
            "Evidence / Reference": "Base Prep run cb1b9495-1b02-4ea3-bed0-d57d8197501e",
            "Rollback": "Restore the .before_dsproxy_date_filter_20260806T172450Z notebook backups.",
            "Notes": "The earlier heavy write/read attempts were performance failures; the bounded workload completed and produced non-empty prerequisites.",
        }
    )))
    rows.append(upsert(issues, "Issue ID", resolved(
        **{
            "Issue ID": "MIG-ISS-0064",
            "Severity": "High",
            "Component / Step": "EMIOFFBOOKV1 monitoring business window",
            "Error Summary": "Model-live cutoffs of 2026-05-02 removed all available 2026-04-01 validation rows.",
            "Root Cause": "The exported notebook differed from the manually fixed and successfully tested source notebook.",
            "Fix Applied": "Copied the exact tested four-segment cutoff cell (2026-03-31) into exported and migrated notebooks.",
            "Files Changed": "scripts/apply_emioffbookv1_manual_cutoff_fix.py",
            "Deployed Path": "/Workspace/ai_tool_exported/.../EMIOFFBOOKV1_PSI_CSI.ipynb; /Workspace/ai_tool_migrated/.../EMIOFFBOOKV1_PSI_CSI.ipynb",
            "Validation / Result": "PASS: former blocking cell 41 and all downstream cells completed in run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8.",
            "Evidence / Reference": "Manual notebook /Workspace/Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/EMIOFFBOOKV1_PSI_CSI.ipynb; final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8",
            "Rollback": "Restore .before_manual_cutoff_20260807T032049Z backups.",
            "Notes": "Workload-specific alignment with the tested source; not a generic migrator rule.",
        }
    )))
    rows.append(upsert(issues, "Issue ID", resolved(
        **{
            "Issue ID": "MIG-ISS-0065",
            "Severity": "High",
            "Component / Step": "EMIOFFBOOKV1 PSI date selection",
            "Error Summary": "PSI loops synthesized the current run date rather than using dates present in validation data, producing empty inputs.",
            "Root Cause": "The exported notebook lacked the manual notebook's four observed-date fixes.",
            "Fix Applied": "Set seg1, seg2, repeat, and topup PSI date lists from their sorted unique observed dates.",
            "Files Changed": "scripts/apply_emioffbookv1_manual_psi_dates_fix.py",
            "Deployed Path": "/Workspace/ai_tool_exported/.../EMIOFFBOOKV1_PSI_CSI.ipynb; /Workspace/ai_tool_migrated/.../EMIOFFBOOKV1_PSI_CSI.ipynb",
            "Validation / Result": "PASS: all four PSI loops and downstream report cells passed in final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8.",
            "Evidence / Reference": "Manual notebook cells 124, 133, 142, 149; final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8",
            "Rollback": "Restore .before_manual_psi_dates_20260807T034101Z backups.",
            "Notes": "The validated observed date was 2026-04-01.",
        }
    )))
    rows.append(upsert(issues, "Issue ID", resolved(
        **{
            "Issue ID": "MIG-ISS-0066",
            "Severity": "High",
            "Component / Step": "EMIOFFBOOKV1 CSI / pandas 2 compatibility",
            "Error Summary": "CSI_calc silently caught an internal pandas-2 failure and returned an empty DataFrame, causing KeyError: csi_decile at cell 50.",
            "Root Cause": "The automatic conversion replaced DataFrame.append only; it missed pandas-2 value_counts column names, chained assignments, and concat handling already fixed in the tested manual Imports notebook.",
            "Fix Applied": "Copied the exact manually tested pandas-2 CSI_calc implementation into exported and migrated Imports.ipynb.",
            "Files Changed": "scripts/apply_emioffbookv1_manual_csi_fix.py",
            "Deployed Path": "/Workspace/ai_tool_exported/.../Imports.ipynb; /Workspace/ai_tool_migrated/.../Imports.ipynb",
            "Validation / Result": "PASS final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8: task PASS, 102 OK, 0 failed, 0 runtime-fixed; critical cell 50 and full CSI cell 65 passed.",
            "Evidence / Reference": "Canceled diagnostic run ab81bfda-d25f-4aca-819a-a5a63d5cd527; final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8; JOB_REPORT.md",
            "Rollback": "Restore Imports.before_manual_csi_* backups.",
            "Notes": "Permanent workload patch is local and can be committed with the remaining migration changes later.",
        }
    )))
    rows.append(upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0067",
        "Status": "Decision Required",
        "Severity": "Medium",
        "Component / Step": "Post-migration correctness review / notifications",
        "Error Summary": "Migrated cells 94, 97, 100, and 103 neutralize Slack image uploads that are active in the manually tested notebook.",
        "Root Cause": "The migration safety policy disabled external Slack side effects during validation.",
        "Fix Applied": "No change applied; enabling these cells would send external messages and requires explicit user approval.",
        "Files Changed": "None for this finding",
        "Deployed Path": "/Workspace/ai_tool_migrated/.../EMIOFFBOOKV1_PSI_CSI.ipynb",
        "Validation / Result": "Execution PASS and downstream correctness unaffected. Production notification parity remains a user decision.",
        "Resolution Date": None,
        "Evidence / Reference": "Migration reviewer diff: migrated cells 94/97/100/103 versus manual cells 237/246/256/266.",
        "Rollback": "Not applicable.",
        "Notes": "This is not a data-path blocker, but it is a semantic difference beyond performance.",
    }))

    jobs = workbook["Job_Reference"]
    job_mapping = columns(jobs)
    job_row = next(
        r for r in range(2, jobs.max_row + 1)
        if str(jobs.cell(r, job_mapping["Source Job ID"]).value) == "907958413087457"
    )
    jobs.cell(job_row, job_mapping["Notes"], "Gated task 2 EMIOFFBOOKV1_Monitoring execution PASS. Final run 0a6b0eaa-606b-4e1d-84ee-889af4f43ac8: 102 OK, 0 failed, 0 fixed. No data-path reviewer blockers. Await decision on four neutralized Slack image-upload cells before advancing to EMIOFFBOOKV1_STABLE_Monitoring.")
    jobs.cell(job_row, job_mapping["Last Updated"], TODAY)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": "TRK-20260807-001",
        "Date": TODAY,
        "Action": "Validated gated EMIOFFBOOKV1 monitoring migration",
        "Issue ID": "MIG-ISS-0063; MIG-ISS-0064; MIG-ISS-0065; MIG-ISS-0066; MIG-ISS-0067",
        "Changed By": "Param / Codex",
        "Details": "Resolved prerequisite, cutoff, observed-date, and pandas-2 CSI blockers; final task run passed 102/102 executable cells. Recorded the remaining Slack-notification parity decision and stopped before task 3.",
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
