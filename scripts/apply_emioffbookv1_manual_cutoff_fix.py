#!/usr/bin/env python3
"""Align EMIOFFBOOKV1 model-live cutoffs with the manually tested notebook."""

from __future__ import annotations

import argparse
import copy
import json
import re
from datetime import datetime, timezone

import requests

from create_amount_models_resume_job import (
    CONFIG,
    OciSigner,
    download_notebook,
    set_source,
    source_text,
    upload_notebook,
)


MANUAL_PATH = (
    "/Workspace/Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/"
    "EMIOFFBOOKV1_PSI_CSI.ipynb"
)
TARGET_PATHS = (
    "/Workspace/ai_tool_exported/notebooks/Users/ujjwal.jain@navi.com/"
    "Amount_Models_Monitoring/EMIOFFBOOKV1_PSI_CSI.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/"
    "EMIOFFBOOKV1_PSI_CSI.ipynb",
)

EXPECTED_ASSIGNMENTS = (
    "seg1_model_live_date   = '2026-03-31'",
    "seg2_model_live_date   = '2026-03-31'",
    "repeat_model_live_date = '2026-03-31'",
    "topup_model_live_date  = '2026-03-31'",
)


def manual_cutoff_source(notebook: dict) -> str:
    matches = []
    for cell in notebook.get("cells", []):
        source = source_text(cell)
        if all(assignment in source for assignment in EXPECTED_ASSIGNMENTS):
            matches.append(source)
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one tested cutoff cell in {MANUAL_PATH}; found {len(matches)}"
        )
    return matches[0]


def patch_notebook(notebook: dict, tested_source: str) -> tuple[dict, int]:
    updated = copy.deepcopy(notebook)
    changed = 0
    for cell in updated.get("cells", []):
        source = source_text(cell)
        if not all(re.search(rf"(?m)^{name}\s*=", source) for name in (
            "seg1_model_live_date",
            "seg2_model_live_date",
            "repeat_model_live_date",
            "topup_model_live_date",
        )):
            continue
        if all(assignment in source for assignment in EXPECTED_ASSIGNMENTS):
            continue
        if "2026-05-02" not in source:
            raise RuntimeError("Found cutoff cell with an unexpected value")
        set_source(cell, tested_source)
        changed += 1
    return updated, changed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    tested_source = manual_cutoff_source(download_notebook(session, MANUAL_PATH))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result = []
    for path in TARGET_PATHS:
        original = download_notebook(session, path)
        updated, changed = patch_notebook(original, tested_source)
        item = {"path": path, "changed_cells": changed, "applied": False}
        if args.apply and changed:
            backup = path.replace(".ipynb", f".before_manual_cutoff_{stamp}.ipynb")
            upload_notebook(session, backup, original)
            upload_notebook(session, path, updated)
            _, verify_changed = patch_notebook(
                download_notebook(session, path), tested_source
            )
            if verify_changed:
                raise RuntimeError(f"Uploaded notebook did not verify: {path}")
            item.update({"applied": True, "backup": backup})
        result.append(item)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
