#!/usr/bin/env python3
"""Compare exported, migrated, and manually fixed Amount Models helper code."""

from __future__ import annotations

import ast
import difflib
import json
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


BASE = "Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/read_fl_tables.ipynb"
PATHS = {
    "exported": f"/Workspace/ai_tool_exported/notebooks/{BASE}",
    "migrated": (
        "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
        f"{BASE}"
    ),
    "manual": f"/Workspace/{BASE}",
}
FUNCTIONS = {
    "read_data_from_s3",
    "get_current_fl_versions",
    "get_features_for_version",
    "get_versions_and_path",
    "get_spade_fl_version",
    "load_filtered_data",
    "merge_dataframes",
    "read_spade_table",
    "get_fl_table",
}


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def functions(notebook: dict) -> dict[str, dict]:
    found = {}
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        try:
            tree = ast.parse(source)
        except SyntaxError:
            continue
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) and node.name in FUNCTIONS:
                found[node.name] = {
                    "cell": index,
                    "source": ast.get_source_segment(source, node) or source,
                }
    return found


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    extracted = {}
    errors = {}
    for label, path in PATHS.items():
        try:
            extracted[label] = functions(download_notebook(session, path))
        except Exception as exc:
            errors[label] = repr(exc)

    diffs = {}
    if "manual" in extracted:
        for other in ("exported", "migrated"):
            if other not in extracted:
                continue
            for name in sorted(FUNCTIONS):
                left = extracted[other].get(name, {}).get("source", "")
                right = extracted["manual"].get(name, {}).get("source", "")
                diffs[f"{other}_vs_manual:{name}"] = "\n".join(
                    difflib.unified_diff(
                        left.splitlines(), right.splitlines(),
                        fromfile=f"{other}:{name}", tofile=f"manual:{name}", lineterm="",
                    )
                )

    print(json.dumps({"paths": PATHS, "errors": errors, "functions": extracted, "diffs": diffs}, indent=2))


if __name__ == "__main__":
    main()
