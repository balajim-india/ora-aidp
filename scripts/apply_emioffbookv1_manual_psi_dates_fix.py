#!/usr/bin/env python3
"""Use observed live dates in EMIOFFBOOKV1 PSI loops, matching the tested notebook."""

from __future__ import annotations

import argparse
import copy
import json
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


TARGET_PATHS = (
    "/Workspace/ai_tool_exported/notebooks/Users/ujjwal.jain@navi.com/"
    "Amount_Models_Monitoring/EMIOFFBOOKV1_PSI_CSI.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/"
    "EMIOFFBOOKV1_PSI_CSI.ipynb",
)
SEGMENTS = ("seg1", "seg2", "repeat", "topup")


def old_block(segment: str) -> str:
    return f'''{segment}_dates = []
for diff in range(len({segment}_unique_dates)-1, -1, -1):
    date = str((curr_timestamp-timedelta(days=diff)).date())
    {segment}_dates.append(date)'''


def new_block(segment: str) -> str:
    return f'''# Workload-specific fix copied from the manually tested notebook:
# use dates present in the validation data instead of synthesizing dates from
# the current run date (which can be months later than a migration test window).
{segment}_dates = sorted({segment}_unique_dates)'''


def patch_notebook(notebook: dict) -> tuple[dict, int]:
    updated = copy.deepcopy(notebook)
    changed = 0
    for cell in updated.get("cells", []):
        source = source_text(cell)
        revised = source
        for segment in SEGMENTS:
            if old_block(segment) in revised:
                revised = revised.replace(old_block(segment), new_block(segment), 1)
                changed += 1
        if revised != source:
            set_source(cell, revised)
    return updated, changed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result = []
    for path in TARGET_PATHS:
        original = download_notebook(session, path)
        updated, changed = patch_notebook(original)
        item = {"path": path, "changed_blocks": changed, "applied": False}
        if changed not in (0, len(SEGMENTS)):
            raise RuntimeError(f"Expected 0 or 4 date blocks in {path}; found {changed}")
        if args.apply and changed:
            backup = path.replace(".ipynb", f".before_manual_psi_dates_{stamp}.ipynb")
            upload_notebook(session, backup, original)
            upload_notebook(session, path, updated)
            _, verify_changed = patch_notebook(download_notebook(session, path))
            if verify_changed:
                raise RuntimeError(f"Uploaded notebook did not verify: {path}")
            item.update({"applied": True, "backup": backup})
        result.append(item)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
