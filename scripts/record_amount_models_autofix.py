"""Record Amount Models comparison findings and generalized migrator fixes."""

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
TODAY = datetime(2026, 8, 5)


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


def find_row(sheet, field: str, value: str) -> int:
    column = columns(sheet)[field]
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, column).value) == value:
            return row
    raise RuntimeError(f"Could not find {field}={value!r} in {sheet.title}")


def upsert(sheet, key_field: str, values: dict) -> int:
    mapping = columns(sheet)
    key = values[key_field]
    row = next(
        (
            index
            for index in range(2, sheet.max_row + 1)
            if str(sheet.cell(index, mapping[key_field]).value) == str(key)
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


def expand_table(sheet) -> None:
    last_column = get_column_letter(sheet.max_column)
    for table in sheet.tables.values():
        table.ref = f"A1:{last_column}{sheet.max_row}"
    sheet.auto_filter.ref = f"A1:{last_column}{sheet.max_row}"


COMMON = {
    "Date Reported": TODAY,
    "Status": "Resolved - rerun required",
    "Environment": "AIDP ap-mumbai-1",
    "Source Platform": "Databricks",
    "Source Job Name": "Amount_Models_Monitoring",
    "Source Job ID": "907958413087457",
    "AI-DP Workflow Name": "ai_tool_Amount_Models_Monitoring",
    "AI-DP Workflow Key": "aeb39c59-e848-4b07-9766-c39bc7f6a7e5",
    "Migration Cluster Name": "Amount Models migration control cluster",
    "Migration Cluster Key": "bbf56cf8-faaf-4503-8ea1-ff136f1ba1bb",
    "Resolution Date": TODAY,
    "Owner": "Param / Codex",
    "Last Updated": TODAY,
    "Git PR Required": "Yes",
    "Git PR Status": "Not created",
}


def main() -> None:
    BACKUP_DIR.mkdir(parents=True, exist_ok=True)
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup = BACKUP_DIR / (
        f"AI_Migration_Issue_Fix_Tracker_before_Amount_Models_autofix_{stamp}.xlsx"
    )
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]
    rows = []

    rows.append(upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0037",
        "Severity": "High",
        "Component / Step": "Step 5 validation / data-unavailability handling",
        "Error Summary": (
            "Four of eight task notebooks were PARTIAL. Base Prep cell 26 hit a stale "
            "Spark backing file; EMIOFFBOOK cell 38 returned four empty frames; Stable "
            "cell 51 referenced a variable not assigned because its input loop had zero "
            "rows; TenureV5 reported two missing-data cells. The fixer also persisted "
            "migration-time empty-data guards in TenureV5."
        ),
        "Root Cause": (
            "Side-by-side comparison showed the terminal failing business-logic cells "
            "were unchanged from the tested exported originals. Validation data was "
            "empty, filtered out, or concurrently replaced on AIDP. The classifier was "
            "too narrow and treated downstream symptoms as code failures; AI-generated "
            "skip guards could then be accepted as production code."
        ),
        "Fix Applied": (
            "Added a machine-readable DATA_UNAVAILABLE_AT_MIGRATION verdict and explicit "
            "data-note handling, classified Spark stale-file and empty-data signatures, "
            "switched the task to code-only continuation, restored the deterministic "
            "translation before saving, rejected newly invented migration-time empty-data "
            "guards, strengthened the fixer prompt to preserve source business logic, "
            "and changed resume logic so --skip-migrated retries registry entries whose "
            "status is PARTIAL/PARTIAL_DATA_UNAVAILABLE/ERROR instead of promoting them "
            "to PASS merely because an output file exists."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; scripts/agent_migrate.py; "
            "tests/test_data_unavailable_classification.py; tests/test_migration_registry.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; "
            "/Workspace/testing/param/AI_TOOL/scripts/agent_migrate.py"
        ),
        "Validation / Result": (
            "All targeted regressions passed; final selected suite: 68 passed plus 3 "
            "subtests. Remote deployment verified byte-for-byte by SHA-256. New non-PASS resume cases passed; the "
            "broader registry file retains two pre-existing canonical-key expectation "
            "failures. Existing PARTIAL notebooks require rerun."
        ),
        "Evidence / Reference": (
            "reports/amount_models_failed_comparison; "
            "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/JOB_REPORT.md; "
            "run 8e16c66f-2ddd-4967-92d9-38e637120554"
        ),
        "Rollback": (
            "reports/deployment_backups/job_migrate_before_amount_autofix_20260805T024636Z.py; "
            "reports/deployment_backups/agent_migrate_before_amount_autofix_20260805T024636Z.py"
        ),
        "Notes": "Tool fix is deployed; no failed notebook was overwritten during comparison.",
    }))

    rows.append(upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0038",
        "Severity": "Medium",
        "Component / Step": "Deterministic cell rewrite / Spark display compatibility",
        "Error Summary": (
            "Spark DataFrame method calls such as groupBy(...).count().display() and "
            "filter(col(...)).display() failed on AIDP and consumed AI retry rounds."
        ),
        "Root Cause": (
            "The correct DataFrame.display to display(DataFrame) conversion existed only "
            "as prompt guidance; it was not a deterministic pre-execution rewrite."
        ),
        "Fix Applied": (
            "Added a conservative AST source-span rewrite for proven Spark DataFrame "
            "chains. Ambiguous pandas, Plotly, PIL, or bare df.display calls remain "
            "untouched for type-aware handling."
        ),
        "Files Changed": "scripts/job_migrate.py; tests/test_navi_manual_improvements.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py",
        "Validation / Result": (
            "Exact Amount Models groupBy/filter patterns pass; non-Spark and idempotency "
            "regressions pass in the targeted suite."
        ),
        "Evidence / Reference": (
            "EMIOFFBOOKV1_PSI_CSI cells 26/33 and Stable execution_log.txt; "
            "tests/test_navi_manual_improvements.py"
        ),
        "Rollback": "Use the job_migrate deployment backup recorded under MIG-ISS-0037.",
        "Notes": "Compatibility-only rewrite; no business filters or model identifiers change.",
    }))

    rows.append(upsert(issues, "Issue ID", {
        **COMMON,
        "Issue ID": "MIG-ISS-0039",
        "Severity": "High",
        "Component / Step": "Step 5 AI fix candidate validation",
        "Error Summary": (
            "A TenureV5 retry submitted the prose sentence 'Still 0. Let me investigate "
            "the join more carefully.' as executable Python, causing a new SyntaxError."
        ),
        "Root Cause": (
            "The response filter used English-prefix heuristics and did not parse-check "
            "ordinary Python candidates before execution."
        ),
        "Fix Applied": (
            "Added syntax validation: when the original Python parses and the proposed "
            "fix does not, retain the original code and log the rejected candidate. "
            "Non-Python magic cells keep their existing runtime validation path."
        ),
        "Files Changed": "scripts/agent_migrate.py; tests/test_fix_candidate_validation.py",
        "Deployed Path": "/Workspace/testing/param/AI_TOOL/scripts/agent_migrate.py",
        "Validation / Result": (
            "Exact prose regression, valid Python, and Scala-magic cases pass within the "
            "targeted suite."
        ),
        "Evidence / Reference": (
            "TenureV5 execution_log.txt around cell 30 attempt 2; "
            "tests/test_fix_candidate_validation.py"
        ),
        "Rollback": "Use the agent_migrate deployment backup recorded under MIG-ISS-0037.",
        "Notes": "Prevents model-response formatting errors from becoming notebook changes.",
    }))

    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_columns = columns(jobs)
    jobs.cell(job_row, job_columns["Notes"], (
        "Managed migration run 8e16c66f-2ddd-4967-92d9-38e637120554 finished: "
        "4 PASS, 4 PARTIAL, 0 running. Source-vs-migrated review confirmed the terminal "
        "failures were validation-data gaps, not business-code drift. General fixes "
        "MIG-ISS-0037/0038/0039 are deployed. Step 5 can now be rerun with "
        "skip_migrated=True: confirmed PASS tasks are skipped while the four PARTIAL "
        "tasks are retried automatically."
    ))
    jobs.cell(job_row, job_columns["Last Updated"], TODAY)

    changes = workbook["Tracker_Change_Log"]
    change_row = upsert(changes, "Change ID", {
        "Change ID": "TRK-20260805-001",
        "Date": TODAY,
        "Action": "Compared Amount Models PARTIAL notebooks and deployed generalized fixes",
        "Issue ID": "MIG-ISS-0037; MIG-ISS-0038; MIG-ISS-0039",
        "Changed By": "Param / Codex",
        "Details": (
            "Compared all four exported originals against migrated outputs and execution "
            "artifacts; added accurate data-unavailability continuation, deterministic "
            "Spark display rewriting, migration-time guard rejection, and Python fix "
            "syntax validation; corrected resume mode to retry non-PASS registry entries; "
            "deployed job_migrate.py and agent_migrate.py with SHA-256 verification."
        ),
    })

    for sheet in (issues, jobs, changes):
        expand_table(sheet)
    workbook.save(TRACKER)

    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE_ROWS={rows}")
    print(f"CHANGE_ROW={change_row}")


if __name__ == "__main__":
    main()
