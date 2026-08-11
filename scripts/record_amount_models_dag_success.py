"""Record the successful Amount Models DAG build in the canonical tracker."""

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


def find_row(sheet, field: str, value: str) -> int:
    column = columns(sheet)[field]
    for row in range(2, sheet.max_row + 1):
        if str(sheet.cell(row, column).value) == value:
            return row
    raise RuntimeError(f"Could not find {field}={value!r} in {sheet.title}")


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
        f"AI_Migration_Issue_Fix_Tracker_before_Amount_Models_DAG_{timestamp}.xlsx"
    )
    shutil.copy2(TRACKER, backup)

    workbook = load_workbook(TRACKER)
    jobs = workbook["Job_Reference"]
    job_row = find_row(jobs, "Source Job ID", "907958413087457")
    job_columns = columns(jobs)
    updates = {
        "Manifest / Report Location": (
            "/Workspace/testing/param/AI_TOOL/reports/dbx_export/"
            "export_dbx_job_907958413087457_2026-08-04T14:56:31Z-99d91360.json; "
            "/Workspace/testing/param/AI_TOOL/reports/"
            "dbx_job_907958413087457_manifest.json"
        ),
        "Notes": (
            "Steps 2 and 3 completed. DAG manifest: 8 tasks, 2 execution layers, "
            "14 dependency references across 3 unique shared notebooks, all present. "
            "Proceed to Step 4 data-availability check."
        ),
        "Last Updated": TODAY,
    }
    for field, value in updates.items():
        jobs.cell(job_row, job_columns[field], value)

    changes = workbook["Tracker_Change_Log"]
    change_id = "TRK-20260804-005"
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
                "Built and verified Amount Models migration DAG",
                "MIG-ISS-0036",
                "Param / Codex",
                (
                    "Step 3 completed with exit code 0. The manifest contains 8 tasks "
                    "in 2 layers and 14 dependency references to 3 unique notebooks; "
                    "every task and dependency path exists in the export snapshot."
                ),
            ]
        )
        copy_row_style(changes, source_row, changes.max_row)
        change_row = changes.max_row

    expand_table(jobs, "JobReferenceTable")
    expand_table(changes, "TrackerChangeLogTable")
    workbook.save(TRACKER)

    print(f"TRACKER={TRACKER}")
    print(f"BACKUP={backup}")
    print(f"JOB_ROW={job_row}")
    print(f"CHANGE_ROW={change_row}")


if __name__ == "__main__":
    main()
