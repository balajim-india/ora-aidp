"""Read-only inspection of MLflow handling in the live BSRISK scoring notebook."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402


NOTEBOOK_PATH = (
    "/Workspace/Users/vaibhav.tripathi@navi.com/BSRISK/"
    "Scoring_Job/bsrisk_scoring.ipynb"
)
KEYWORDS = (
    "mlflow",
    "experiment",
    "run_id",
    "model_folder_path.csv",
    "download_artifacts",
    "infer_fn",
    "scaling_files_path",
    "model_file_path",
    "pipeline_path",
    "oracle",
    "modified",
    "commented out",
    "omitted",
    "oidlutils",
    "/volumes/",
    "read_data_from_s3",
)


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--path", default=NOTEBOOK_PATH)
    args = parser.parse_args()
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    notebook = download_notebook(session, args.path)
    matches = []
    for index, cell in enumerate(notebook.get("cells", [])):
        source = source_text(cell)
        if any(keyword.lower() in source.lower() for keyword in KEYWORDS):
            matches.append({
                "cell": index,
                "cell_type": cell.get("cell_type"),
                "source": source,
            })
    print(json.dumps({
        "path": args.path,
        "total_cells": len(notebook.get("cells", [])),
        "matching_cells": matches,
    }, indent=2))


if __name__ == "__main__":
    main()
