#!/usr/bin/env python3
"""Copy the manually tested pandas-2 CSI implementation into task 2 imports."""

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
    "/Workspace/Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/Imports.ipynb"
)
TARGET_PATHS = (
    "/Workspace/ai_tool_exported/notebooks/Users/ujjwal.jain@navi.com/"
    "Amount_Models_Monitoring/Imports.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/Imports.ipynb",
)


def is_active_csi(source: str) -> bool:
    return bool(re.search(r"(?m)^def CSI_calc\(", source))


def tested_csi_source(notebook: dict) -> str:
    matches = [
        source_text(cell)
        for cell in notebook.get("cells", [])
        if is_active_csi(source_text(cell))
    ]
    if len(matches) != 1:
        raise RuntimeError(
            f"Expected one active CSI_calc cell in {MANUAL_PATH}; found {len(matches)}"
        )
    source = matches[0]
    required = (
        "temp = pd.concat([temp_0, temp_non0])",
        "t1.columns = ['bins', 'count_oot1']",
        "t1_oot.columns = ['bins', 'count_oot2']",
        "t1_all.loc[t1_all['_merge'] == 'both', 'log']",
        "csi_mod_vs_oot = pd.concat([csi_mod_vs_oot, t1_all]",
    )
    if not all(marker in source for marker in required):
        raise RuntimeError("The manual CSI_calc cell is not the expected tested pandas-2 fix")
    return source


def patch_notebook(notebook: dict, tested_source: str) -> tuple[dict, int]:
    updated = copy.deepcopy(notebook)
    matches = [
        cell
        for cell in updated.get("cells", [])
        if is_active_csi(source_text(cell))
    ]
    if len(matches) != 1:
        raise RuntimeError(f"Expected one active CSI_calc target cell; found {len(matches)}")
    if source_text(matches[0]).rstrip() == tested_source.rstrip():
        return updated, 0
    set_source(matches[0], tested_source)
    return updated, 1


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    tested_source = tested_csi_source(download_notebook(session, MANUAL_PATH))
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result = []
    for path in TARGET_PATHS:
        original = download_notebook(session, path)
        updated, changed = patch_notebook(original, tested_source)
        item = {"path": path, "changed_cells": changed, "applied": False}
        if args.apply and changed:
            backup = path.replace(".ipynb", f".before_manual_csi_{stamp}.ipynb")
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
