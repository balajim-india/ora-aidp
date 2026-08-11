#!/usr/bin/env python3
"""Read-only source-vs-migrated audit for the BSRISK E2E rerun."""

from __future__ import annotations

import json
import re
import sys
from pathlib import Path

import requests


REPO = Path(__file__).resolve().parents[1]
CODEX_ROOT = REPO.parent
sys.path[:0] = [
    str(REPO / "scripts"),
    str(CODEX_ROOT / "aidp-helpers"),
    str(CODEX_ROOT),
]

from create_latest_migration_runbook import download_notebook  # noqa: E402
from install_cluster_libraries import get_signer  # noqa: E402


EXPORTED = "/Workspace/ai_tool_exported/notebooks/"
JOB_MIGRATED = (
    "/Workspace/ai_tool_migrated/ai_tool_BSRISK_Scoring_Job/notebooks/"
)
LEGACY_MIGRATED = "/Workspace/ai_tool_migrated/notebooks/"
RELATIVE = "Users/vaibhav.tripathi@navi.com/BSRISK/Scoring_Job/"

TARGETS = {
    "cache_embeddings.ipynb": LEGACY_MIGRATED + RELATIVE + "cache_embeddings.ipynb",
    "ledger_extraction.ipynb": JOB_MIGRATED + RELATIVE + "ledger_extraction.ipynb",
    "embedding_data_prep.ipynb": JOB_MIGRATED + RELATIVE + "embedding_data_prep.ipynb",
    "embeddings_generation.ipynb": JOB_MIGRATED + RELATIVE + "embeddings_generation.ipynb",
    "bsrisk_scoring.ipynb": JOB_MIGRATED + RELATIVE + "bsrisk_scoring.ipynb",
}


def source_text(cell: dict) -> str:
    return "".join(cell.get("source", []))


def active_lines(text: str) -> str:
    return "\n".join(
        line for line in text.splitlines()
        if not line.lstrip().startswith("#")
    )


def findings(cells: list[dict]) -> list[dict]:
    result = []
    for number, cell in enumerate(cells, 1):
        raw = source_text(cell)
        active = active_lines(raw)
        checks = {
            "databricks_task_values": r"dbutils\.jobs\.taskValues\.(?:get|set)\s*\(",
            "databricks_widgets_get": r"dbutils\.widgets\.get\s*\(",
            "databricks_notebook_run": r"dbutils\.notebook\.run\s*\(",
            "unconverted_filestore": r"(?<!/dbfs)/FileStore/",
            "unconverted_dbfs_uri": r"(?:dbfs:/|(?<![\w/])/dbfs/)",
            "unconverted_s3": r"s3[an]?://",
            "invoke_job_dependency": r"/Workspace/dbc/invoke_job(?:\.ipynb)?",
            "runtime_pip": r"(?:%pip|!pip|subprocess\.[^(]+\([^\n]*pip)",
            "recursive_import_libraries": r"\bimport_libraries\s*\(\s*\)",
            "stubbed_cell": r"^\s*pass\s*(?:#.*)?$",
        }
        for kind, pattern in checks.items():
            if re.search(pattern, active, re.MULTILINE | re.IGNORECASE):
                result.append({"cell": number, "kind": kind})

        for match in re.finditer(r"(?m)^\s*%run\s+([^\n#]+)", active):
            path = match.group(1).strip().strip("'\"")
            if not path.startswith(JOB_MIGRATED):
                result.append({"cell": number, "kind": "non_job_migrated_run", "path": path})

        for match in re.finditer(
            r"oidlUtils\.parameters\.setTaskValue\s*\(([^\n]*)\)", active
        ):
            if "str(" not in match.group(1):
                result.append({"cell": number, "kind": "task_value_not_stringified"})

        for match in re.finditer(
            r"oidlUtils\.parameters\.getParameter\s*\(([^\n]*)\)", active
        ):
            args = match.group(1)
            if "," not in args:
                result.append({"cell": number, "kind": "get_parameter_missing_default"})
            elif re.search(r",\s*\d+\s*$", args):
                result.append({"cell": number, "kind": "numeric_parameter_default"})
    return result


def main() -> None:
    session = requests.Session()
    session.auth = get_signer()
    report = []
    for name, target in TARGETS.items():
        source = EXPORTED + RELATIVE + name
        try:
            source_nb = download_notebook(session, source)
            target_nb = download_notebook(session, target)
        except Exception as exc:
            report.append({
                "notebook": name,
                "source": source,
                "migrated": target,
                "error": f"{type(exc).__name__}: {exc}",
            })
            continue
        source_cells = source_nb.get("cells", [])
        target_cells = target_nb.get("cells", [])
        changed = [
            index
            for index, (left, right) in enumerate(
                zip(source_cells, target_cells), 1
            )
            if source_text(left) != source_text(right)
        ]
        report.append({
            "notebook": name,
            "source": source,
            "migrated": target,
            "source_cells": len(source_cells),
            "migrated_cells": len(target_cells),
            "cell_count_preserved": len(source_cells) == len(target_cells),
            "changed_cells": changed,
            "findings": findings(target_cells),
        })

    # The cache notebook named by the user lives under the legacy output root.
    # Record whether the current job-scoped output also exists and whether the
    # two copies are identical; a fresh E2E run uses the job-scoped base.
    job_cache_path = JOB_MIGRATED + RELATIVE + "cache_embeddings.ipynb"
    try:
        job_cache = download_notebook(session, job_cache_path)
        legacy_cache = download_notebook(session, TARGETS["cache_embeddings.ipynb"])
        report.append({
            "notebook": "cache_embeddings_output_roots",
            "legacy_path": TARGETS["cache_embeddings.ipynb"],
            "job_scoped_path": job_cache_path,
            "identical": json.dumps(legacy_cache, sort_keys=True) == json.dumps(
                job_cache, sort_keys=True
            ),
        })
    except Exception as exc:
        report.append({
            "notebook": "cache_embeddings_output_roots",
            "job_scoped_path": job_cache_path,
            "error": f"{type(exc).__name__}: {exc}",
        })

    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main()
