#!/usr/bin/env python3
"""Read-only scan for internal gateway/JSON logic in BSRISK notebooks."""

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


EXPORT_ROOT = "/Workspace/ai_tool_exported/notebooks/"
RELATIVE_ROOT = "Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/"
NAMES = (
    "cache_embeddings.ipynb",
    "ledger_extraction.ipynb",
    "embedding_data_prep.ipynb",
    "embeddings_generation.ipynb",
    "upsert_embeddings.ipynb",
    "bsrisk_scoring.ipynb",
)
PATTERN = re.compile(
    r"gateway|requests?\.|urllib|https?://|\.json\s*\(|json\.loads|response|download",
    re.IGNORECASE,
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def scan(notebook: dict) -> list[dict]:
    return [
        {"cell": index + 1, "source": source_text(cell)}
        for index, cell in enumerate(notebook.get("cells", []))
        if PATTERN.search(source_text(cell))
    ]


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    results = []
    for name in NAMES:
        exported_path = EXPORT_ROOT + RELATIVE_ROOT + name
        working_path = "/Workspace/" + RELATIVE_ROOT + name
        exported = download_notebook(session, exported_path)
        working = download_notebook(session, working_path)
        exported_cells = exported.get("cells", [])
        working_cells = working.get("cells", [])
        diffs = []
        for index in range(max(len(exported_cells), len(working_cells))):
            before = source_text(exported_cells[index]) if index < len(exported_cells) else ""
            after = source_text(working_cells[index]) if index < len(working_cells) else ""
            if before == after or not PATTERN.search(before + "\n" + after):
                continue
            diffs.append({
                "cell": index + 1,
                "diff": "\n".join(difflib.unified_diff(
                    before.splitlines(), after.splitlines(),
                    fromfile="exported", tofile="working", lineterm="",
                )),
            })
        results.append({
            "name": name,
            "exported_path": exported_path,
            "working_path": working_path,
            "exported_matches": scan(exported),
            "working_matches": scan(working),
            "gateway_related_diffs": diffs,
        })
    print(json.dumps(results, indent=2))


if __name__ == "__main__":
    main()
