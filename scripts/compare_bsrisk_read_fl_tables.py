"""Read-only comparison of exported and migrated read_fl_tables functions."""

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


EXPORTED = (
    "/Workspace/ai_tool_exported/notebooks/Users/kartikeya.agarwal@navi.com/"
    "auto_fl_table_generation/read_fl_tables.ipynb"
)
MIGRATED = (
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/"
    "Users/kartikeya.agarwal@navi.com/auto_fl_table_generation/read_fl_tables.ipynb"
)
NEEDLES = ("get_spade_fl_version", "get_fl_table", "return res")


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def matching_cells(notebook: dict) -> list[dict]:
    result = []
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if any(needle in source for needle in NEEDLES):
            result.append({"cell": index, "source": source})
    return result


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    exported = download_notebook(session, EXPORTED)
    migrated = download_notebook(session, MIGRATED)
    source_matches = matching_cells(exported)
    migrated_matches = matching_cells(migrated)
    source_text_all = "\n\n".join(item["source"] for item in source_matches)
    migrated_text_all = "\n\n".join(item["source"] for item in migrated_matches)
    diff = "\n".join(difflib.unified_diff(
        source_text_all.splitlines(),
        migrated_text_all.splitlines(),
        fromfile="exported/read_fl_tables.ipynb",
        tofile="migrated/read_fl_tables.ipynb",
        lineterm="",
    ))
    print(json.dumps({
        "exported_path": EXPORTED,
        "migrated_path": MIGRATED,
        "exported_total_cells": len(exported.get("cells", [])),
        "migrated_total_cells": len(migrated.get("cells", [])),
        "exported_matches": source_matches,
        "migrated_matches": migrated_matches,
        "exported_contains_return_res": "return res" in source_text_all,
        "migrated_contains_return_res": "return res" in migrated_text_all,
        "diff": diff,
    }, indent=2))


if __name__ == "__main__":
    main()
