#!/usr/bin/env python3
"""Upsert the BSRISK long-cell recovery/validation fix into the tracker."""

from __future__ import annotations

import shutil
from copy import copy
from datetime import datetime
from pathlib import Path

from openpyxl import load_workbook
from openpyxl.utils import get_column_letter


ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
TRACKER = ROOT / "AI_Migration_Issue_Fix_Tracker.xlsx"


def copy_style(sheet, source_row: int, target_row: int) -> None:
    for column in range(1, sheet.max_column + 1):
        source = sheet.cell(source_row, column)
        target = sheet.cell(target_row, column)
        if source.has_style:
            target._style = copy(source._style)
        target.number_format = source.number_format
        target.alignment = copy(source.alignment)
        target.protection = copy(source.protection)


def upsert(sheet, key_header: str, key: str, values: dict) -> str:
    headers = [cell.value for cell in sheet[1]]
    columns = {name: index + 1 for index, name in enumerate(headers)}
    row = next(
        (r for r in range(2, sheet.max_row + 1)
         if str(sheet.cell(r, columns[key_header]).value) == key),
        None,
    )
    action = "updated"
    if row is None:
        row = sheet.max_row + 1
        copy_style(sheet, sheet.max_row, row)
        action = "added"
    for header in headers:
        sheet.cell(row, columns[header], values.get(header))
    return action


def expand(sheet, table_name: str) -> None:
    ref = f"A1:{get_column_letter(sheet.max_column)}{sheet.max_row}"
    if table_name in sheet.tables:
        sheet.tables[table_name].ref = ref
    sheet.auto_filter.ref = ref


def main() -> None:
    stamp = datetime.now().strftime("%Y%m%dT%H%M%S")
    backup_dir = ROOT / "path_replacement_backups"
    backup_dir.mkdir(parents=True, exist_ok=True)
    backup = backup_dir / f"AI_Migration_Issue_Fix_Tracker_before_MIG-ISS-0062_{stamp}.xlsx"
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    issues = workbook["Issues_Fixes"]
    now = datetime(2026, 8, 7)
    issue = {
        "Issue ID": "MIG-ISS-0062",
        "Date Reported": now,
        "Status": "Validation in progress",
        "Severity": "High",
        "Environment": "NAVI AI-DP",
        "Source Platform": "Databricks",
        "Source Job Name": "BSRISK Scoring Job",
        "Source Job ID": "908233304254603",
        "AI-DP Workflow Name": "ai_tool_BSRISK_Scoring_Job",
        "AI-DP Workflow Key": "35d51069-51f0-4109-b140-c6584b4a7f10",
        "Migration Cluster Name": "ai_tool_scoring",
        "Migration Cluster Key": "cd1242aa-744f-4b1d-b999-bf755e3e4760",
        "Component / Step": "Step 5 / EmbeddingGeneration long inference validation",
        "Error Summary": (
            "The migration WebSocket disconnected during the long embedding inference "
            "cell. A replacement kernel lost torch, dataloader, device, outputs, and "
            "dids; downstream CSV, base_embeddings table, and Scoring then failed."
        ),
        "Root Cause": (
            "AIDP notebook automation can replace the kernel after a long WebSocket "
            "transport loss. The migrator previously retried only the interrupted cell "
            "without restoring prior task state; batch_size=16 plus per-batch output also "
            "kept validation near the connection-duration/output limit."
        ),
        "Fix Applied": (
            "Added task-scoped in-memory execution journaling with a boolean kernel marker; "
            "after connection loss the engine replays successful prerequisite cells before "
            "retrying. Added a narrowly matched execution-only BSRISK validation override "
            "using batch_size=32 and logging every 100 batches. Saved migrated code and "
            "ai_tool_exported remain unchanged."
        ),
        "Files Changed": (
            "scripts/job_migrate.py; scripts/cluster_session.py; "
            "tests/test_long_cell_state_recovery.py; "
            "tests/test_bsrisk_validation_performance_override.py"
        ),
        "Deployed Path": (
            "/Workspace/testing/param/AI_TOOL/scripts/job_migrate.py; "
            "/Workspace/testing/param/AI_TOOL/scripts/cluster_session.py"
        ),
        "Validation / Result": (
            "67 focused tests passed. Live scoped run replayed 43 prerequisite cells and "
            "restored torch/dataloader/device without NameError. Full six-task clean "
            "conversion run 1cd0de73-3e5b-4e6b-a741-704767039562 is in progress."
        ),
        "Owner": "Param / Codex",
        "Last Updated": now,
        "Evidence / Reference": (
            "Scoped run 16376f2a-77fe-4b60-9d8b-cdbf3b149fc0; full run "
            "1cd0de73-3e5b-4e6b-a741-704767039562; deployed SHA job_migrate.py "
            "30d29bea4ef10b91eef3c43b548a37d4734402acbee6b39f30faf42172c9bd2c."
        ),
        "Rollback": (
            "Restore job_migrate.before_long_cell_recovery_20260807T042631Z.py and "
            "cluster_session.before_long_cell_recovery_20260807T042631Z.py."
        ),
        "Notes": (
            "No notebook under /Workspace/ai_tool_exported was modified. No UUID or "
            "persistent run-token mechanism was introduced."
        ),
        "Git PR Required": "Yes",
        "Git PR Status": "Required - not raised",
    }
    issue_action = upsert(issues, "Issue ID", "MIG-ISS-0062", issue)

    changes = workbook["Tracker_Change_Log"]
    change = {
        "Change ID": "TRK-20260807-001",
        "Date": now,
        "Action": "Added BSRISK long-cell state recovery and validation acceleration",
        "Issue ID": "MIG-ISS-0062",
        "Changed By": "Param / Codex",
        "Details": (
            "Replays prerequisite state after WebSocket kernel replacement and applies "
            "a BSRISK-only execution-copy batch/logging optimization; production notebook "
            "source remains unchanged."
        ),
    }
    # Tracker headers are stable but use their actual names when present.
    headers = [cell.value for cell in changes[1]]
    change_values = {header: change.get(header) for header in headers}
    change_action = upsert(changes, headers[0], "TRK-20260807-001", change_values)

    expand(issues, "IssuesFixesTable")
    expand(changes, "TrackerChangeLogTable")
    workbook.save(TRACKER)
    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"ISSUE={issue_action}")
    print(f"CHANGE={change_action}")


if __name__ == "__main__":
    main()
