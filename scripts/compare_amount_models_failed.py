"""Download and compare the PARTIAL Amount Models notebooks on AIDP.

The exported copy is the source snapshot consumed by the migrator.  The
migrated copy is the generated AIDP notebook.  Files are written beneath the
repository's reports directory so normal diff tools can inspect them without
modifying either remote notebook.
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook  # noqa: E402
from monitor_bsrisk_runbook import download_file  # noqa: E402


SOURCE_ROOT = "/Workspace/ai_tool_exported/notebooks"
TARGET_ROOT = (
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks"
)
RELATIVE_ROOT = "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring"
NOTEBOOKS = (
    "Model_Monitoring_Base_Prep.ipynb",
    "EMIOFFBOOKV1_PSI_CSI.ipynb",
    "EMIOFFBOOKV1_STABLE_PSI_CSI.ipynb",
    "TenureV5_PSI_CSI.ipynb",
)
TASKS = {
    "Model_Monitoring_Base_Prep.ipynb": "01_Amount_Models_Monitoring_Base_Prep",
    "EMIOFFBOOKV1_PSI_CSI.ipynb": "02_EMIOFFBOOKV1_Monitoring",
    "EMIOFFBOOKV1_STABLE_PSI_CSI.ipynb": "03_EMIOFFBOOKV1_STABLE_Monitoring",
    "TenureV5_PSI_CSI.ipynb": "08_TenureV5_Monitoring",
}
JOB_OUTPUT_ROOT = "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring"
ARTIFACTS = (
    "analysis_report.md",
    "migration_report.md",
    "test_report.md",
    "execution_log.txt",
)
REPORT_ROOT = REPO_ROOT / "reports" / "amount_models_failed_comparison"


def source_text(cell: dict) -> str:
    source = cell.get("source", "")
    return "".join(source) if isinstance(source, list) else str(source)


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    REPORT_ROOT.mkdir(parents=True, exist_ok=True)

    summary = []
    for name in NOTEBOOKS:
        relative = f"{RELATIVE_ROOT}/{name}"
        source_path = f"{SOURCE_ROOT}/{relative}"
        target_path = f"{TARGET_ROOT}/{relative}"
        source_nb = download_notebook(session, source_path)
        target_nb = download_notebook(session, target_path)

        notebook_dir = REPORT_ROOT / name.removesuffix(".ipynb")
        notebook_dir.mkdir(parents=True, exist_ok=True)
        (notebook_dir / "source.ipynb").write_text(
            json.dumps(source_nb, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        (notebook_dir / "migrated.ipynb").write_text(
            json.dumps(target_nb, indent=2, ensure_ascii=False), encoding="utf-8"
        )

        source_cells = source_nb.get("cells", [])
        target_cells = target_nb.get("cells", [])
        changed = []
        for index in range(max(len(source_cells), len(target_cells))):
            source_cell = source_cells[index] if index < len(source_cells) else {}
            target_cell = target_cells[index] if index < len(target_cells) else {}
            before = source_text(source_cell)
            after = source_text(target_cell)
            if before != after or source_cell.get("cell_type") != target_cell.get("cell_type"):
                changed.append(
                    {
                        "index": index,
                        "source_type": source_cell.get("cell_type"),
                        "target_type": target_cell.get("cell_type"),
                        "source": before,
                        "migrated": after,
                    }
                )
        (notebook_dir / "changed_cells.json").write_text(
            json.dumps(changed, indent=2, ensure_ascii=False), encoding="utf-8"
        )
        artifacts_found = []
        for artifact in ARTIFACTS:
            remote_artifact = (
                f"{JOB_OUTPUT_ROOT}/tasks/{TASKS[name]}/{artifact}"
            )
            content = download_file(session, remote_artifact)
            if content is not None:
                (notebook_dir / artifact).write_bytes(content)
                artifacts_found.append(artifact)
        summary.append(
            {
                "notebook": name,
                "source_path": source_path,
                "target_path": target_path,
                "source_cells": len(source_cells),
                "target_cells": len(target_cells),
                "changed_cells": len(changed),
                "changed_indexes": [item["index"] for item in changed],
                "artifacts": artifacts_found,
            }
        )

    (REPORT_ROOT / "summary.json").write_text(
        json.dumps(summary, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
