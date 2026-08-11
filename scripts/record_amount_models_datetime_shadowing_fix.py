"""Record the generic datetime-import shadowing fix in the shared tracker."""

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
ISSUE_ID = "MIG-ISS-0068"
CHANGE_ID = "TRK-20260807-004"
ENGINE_SHA = "8852bedb909e54ff9fddab45867a772efcc420334e9763038ebe459ca7a2bfbc"
ENGINE_BACKUP = (
    "/Workspace/testing/param/AI_TOOL/scripts/"
    "job_migrate.before_datetime_symbol_guard_20260807T110407Z.py"
)
NOTEBOOK = (
    "/Workspace/ai_tool_code_only_runs/20260807T102344Z/"
    "ai_tool_Amount_Models_Monitoring/notebooks/Users/"
    "ujjwal.jain@navi.com/Amount_Models_Monitoring/Imports.ipynb"
)


def columns(sheet):
    return {cell.value: index + 1 for index, cell in enumerate(sheet[1])}


def copy_row_style(sheet, source_row, target_row):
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


def upsert(sheet, key_field, values):
    mapping = columns(sheet)
    row = next(
        (
            index for index in range(2, sheet.max_row + 1)
            if str(sheet.cell(index, mapping[key_field]).value)
            == str(values[key_field])
        ),
        None,
    )
    if row is None:
        source_row = sheet.max_row
        sheet.append([None] * sheet.max_column)
        row = sheet.max_row
        copy_row_style(sheet, source_row, row)
    for field, value in values.items():
        sheet.cell(row, mapping[field], value)
    return row


def find_row(sheet, field, value):
    mapping = columns(sheet)
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, mapping[field]).value) == str(value):
            return row
    raise RuntimeError(f"Missing {field}={value}")


def expand_table(sheet):
    ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"
    for table in sheet.tables.values():
        table.ref = ref
    sheet.auto_filter.ref = ref


def main():
    BACKUPS.mkdir(parents=True, exist_ok=True)
    stamp = NOW.strftime("%Y%m%dT%H%M%S")
    backup = BACKUPS / (
        f"AI_Migration_Issue_Fix_Tracker_before_{ISSUE_ID}_{stamp}.xlsx"
    )
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]
    issue_row = upsert(issues, "Issue ID", {
        "Issue ID": ISSUE_ID,
        "Date Reported": NOW,
        "Status": "Resolved - interactive rerun required",
        "Severity": "High",
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "Amount_Models_Monitoring",
        "Source Job ID": "907958413087457",
        "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
        "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
        "Migration Cluster Name": "ai_tool_Monitoring_cluster",
        "Migration Cluster Key": "0a71dfb5-3bcc-4abf-ad7d-d7bb2f7ae2c5",
        "Component / Step": "Code-only conversion / implicit Python imports",
        "Error Summary": (
            "Imports.ipynb failed in cell 12 with TypeError: unsupported operand "
            "type(s) for -: 'type' and 'datetime.timedelta'. The converter inserted "
            "from datetime import date before code that subtracts from an upstream "
            "timestamp variable also named date."
        ),
        "Root Cause": (
            "The generic missing-import injector consulted notebook symbol scope only "
            "for alias imports and bare PySpark functions. It did not apply the same "
            "guard to ordinary 'from module import name' statements, so the generated "
            "date import shadowed date = datetime.now() from the preceding cell."
        ),
        "Fix Applied": (
            "Parse every proposed Python import with AST, derive the local names it "
            "would bind under Python semantics, and suppress the import when any bound "
            "name is already defined by the notebook or a %run dependency. Verified "
            "that the current converted artifact no longer contains the generated date "
            "import; retained the original dynamic date arithmetic unchanged."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; tests/test_datetime_implicit_imports.py; "
            "scripts/deploy_datetime_symbol_shadowing_fix.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; " + NOTEBOOK
        ),
        "Validation / Result": (
            "PASS: 13 focused implicit-import regressions passed. Remote engine "
            f"SHA-256 verified as {ENGINE_SHA}. Converted Imports.ipynb cell 12 was "
            "verified without the shadowing import, and its dynamic date logic was "
            "unchanged. Restart/re-execution is required because the failed interactive "
            "kernel may still hold the previously imported date class."
        ),
        "Resolution Date": NOW,
        "Owner": "Param / Codex",
        "Evidence / Reference": (
            "opc-request-id csid9233ed014b38898bf5783872241b/"
            "f8383538172d4d27920fb293d5db8fd0/CF722174EB8646B38B675E4ECC8AB225; "
            "command d78cf3d1-23d1-48e4-8793-e2570c7c074c; "
            f"{NOTEBOOK}; engine backup {ENGINE_BACKUP}."
        ),
        "Rollback": f"Restore {ENGINE_BACKUP} to the shared engine path.",
        "Notes": (
            "Generic mechanical compatibility fix only. No date constants, cutoffs, "
            "filters, model selections, joins, datasets, or other business logic changed."
        ),
        "Last Updated": NOW,
        "Git PR Required": "Yes",
        "Git PR Status": "Not raised - local commit deferred until all tasks finish",
    })

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_columns = columns(jobs)
    old_notes = str(jobs.cell(job_row, job_columns["Notes"]).value or "").rstrip()
    addition = (
        " Generic import-binding guard MIG-ISS-0068 is deployed; Imports.ipynb cell "
        "12 no longer shadows the upstream date timestamp. Interactive rerun required."
    )
    if "MIG-ISS-0068" not in old_notes:
        jobs.cell(job_row, job_columns["Notes"], old_notes + addition)
    jobs.cell(job_row, job_columns["Last Updated"], NOW)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": CHANGE_ID,
        "Date": NOW,
        "Action": "Prevented generated imports from shadowing notebook symbols",
        "Issue ID": ISSUE_ID,
        "Changed By": "Param / Codex",
        "Details": (
            "Added a generic AST-based import-binding guard, deployed and SHA-verified "
            "the shared migrator engine, verified the affected Imports.ipynb cell, and "
            "confirmed that no business dates or filters changed."
        ),
    })

    for sheet in (issues, jobs, changes):
        expand_table(sheet)
    workbook.save(TRACKER)

    verified = load_workbook(TRACKER, read_only=True, data_only=False)
    verified_issues = verified["Issues_Fixes"]
    verified_row = find_row(verified_issues, "Issue ID", ISSUE_ID)
    if verified_issues.cell(
        verified_row, columns(verified_issues)["Validation / Result"]
    ).value is None:
        raise RuntimeError("Tracker verification failed")
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROW={issue_row}")
    print(f"CHANGE_ROW={change_row}")
    print("VERIFIED=true")


if __name__ == "__main__":
    main()
