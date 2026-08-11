"""Read-only source-vs-migrated review for Amount Models Base Prep."""

from __future__ import annotations

import difflib
import json
import re
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


SOURCE = (
    "/Workspace/ai_tool_exported/notebooks/Users/ujjwal.jain@navi.com/"
    "Amount_Models_Monitoring/Model_Monitoring_Base_Prep.ipynb"
)
MIGRATED = (
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/"
    "Model_Monitoring_Base_Prep.ipynb"
)


def text(cell: dict) -> str:
    value = cell.get("source", "")
    return "".join(value) if isinstance(value, list) else str(value)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    source = download_notebook(session, SOURCE)
    migrated = download_notebook(session, MIGRATED)
    old_cells, new_cells = source.get("cells", []), migrated.get("cells", [])
    changed, findings = [], []

    for index in range(max(len(old_cells), len(new_cells))):
        old_cell = old_cells[index] if index < len(old_cells) else {}
        new_cell = new_cells[index] if index < len(new_cells) else {}
        old, new = text(old_cell), text(new_cell)
        if old_cell.get("cell_type") != new_cell.get("cell_type"):
            findings.append({"severity": "BLOCKER", "cell": index, "issue": "cell type changed"})
        if old == new:
            continue
        diff = "\n".join(difflib.unified_diff(
            old.splitlines(), new.splitlines(),
            fromfile="source", tofile="migrated", lineterm="",
        ))
        changed.append({"cell": index, "diff": diff[:8000]})

        old_modes = re.findall(r"\.mode\(\s*['\"]([^'\"]+)", old)
        new_modes = re.findall(r"\.mode\(\s*['\"]([^'\"]+)", new)
        if old_modes != new_modes:
            findings.append({"severity": "BLOCKER", "cell": index, "issue": f"write modes changed {old_modes} -> {new_modes}"})
        if "format(\"delta\")" in old and "format(\"parquet\")" in new:
            findings.append({"severity": "BLOCKER", "cell": index, "issue": "Delta downgraded to Parquet"})

    for index, cell in enumerate(new_cells):
        src = text(cell)
        active = "\n".join(
            line for line in src.splitlines()
            if not line.lstrip().startswith("#")
        )
        checks = [
            (r"\bs3a?://", "IMPORTANT", "leftover S3 URI"),
            (r"\bdbutils\.(?:fs|secrets|widgets|notebook)\b", "IMPORTANT", "active Databricks dbutils API"),
            (r"(?m)^\s*%run\s+(?:\./|\.\./)", "IMPORTANT", "relative %run path"),
            (r"AIDP:\s*empty cell guard", "BLOCKER", "empty-cell migration stub"),
            (r"\.display\(\s*\)", "IMPORTANT", "unconverted object.display()"),
        ]
        for pattern, severity, issue in checks:
            if re.search(pattern, active, re.IGNORECASE):
                findings.append({"severity": severity, "cell": index, "issue": issue})

    print(json.dumps({
        "source": SOURCE,
        "migrated": MIGRATED,
        "source_cells": len(old_cells),
        "migrated_cells": len(new_cells),
        "changed_cell_count": len(changed),
        "findings": findings,
        "changed": changed,
    }, indent=2))


if __name__ == "__main__":
    main()
