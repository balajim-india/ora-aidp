"""Read-only comparison of exported and manually adapted BSRISK notebooks."""

from __future__ import annotations

import difflib
import json
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


EXPORTED_BACKUP = (
    "/Workspace/ai_tool_exported/notebooks/Users/vaibhav.tripathi@navi.com/"
    "BSRISK/Scoring_Job/bsrisk_scoring.ipynb"
)
WORKING = (
    "/Workspace/Users/vaibhav.tripathi@navi.com/BSRISK/"
    "Scoring_Job/bsrisk_scoring.ipynb"
)
RELATED = (
    "mlflow", "model", "tensorflow", "tf.", "keras", "scaling", "feature_list",
    "tiers", "/volumes", "dbfs", "oidlutils", "dbutils", "pandas_udf", "broadcast",
    "run_date", "run_id", "experiment",
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    before = download_notebook(session, EXPORTED_BACKUP)
    after = download_notebook(session, WORKING)
    before_cells = before.get("cells", [])
    after_cells = after.get("cells", [])
    changed = []
    related = []
    for index in range(max(len(before_cells), len(after_cells))):
        old = source_text(before_cells[index]) if index < len(before_cells) else ""
        new = source_text(after_cells[index]) if index < len(after_cells) else ""
        if old == new:
            continue
        item = {
            "cell": index,
            "old_first": next((line.strip() for line in old.splitlines() if line.strip()), "")[:200],
            "new_first": next((line.strip() for line in new.splitlines() if line.strip()), "")[:200],
        }
        changed.append(item)
        combined = (old + "\n" + new).lower()
        if any(keyword in combined for keyword in RELATED):
            diff = "\n".join(difflib.unified_diff(
                old.splitlines(), new.splitlines(),
                fromfile="exported-backup", tofile="working-notebook", lineterm="",
            ))
            related.append({**item, "diff": diff[:12000]})
    print(json.dumps({
        "exported_backup": EXPORTED_BACKUP,
        "working_notebook": WORKING,
        "before_cells": len(before_cells),
        "after_cells": len(after_cells),
        "changed_cell_count": len(changed),
        "changed_cells": changed,
        "model_related_changes": related,
    }, indent=2))


if __name__ == "__main__":
    main()
