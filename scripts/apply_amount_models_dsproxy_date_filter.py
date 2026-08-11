#!/usr/bin/env python3
"""Apply the workload-specific dsproxy date filter to Amount Models Base Prep."""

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


NOTEBOOK_PATHS = (
    "/Workspace/ai_tool_exported/notebooks/Users/ujjwal.jain@navi.com/"
    "Amount_Models_Monitoring/Model_Monitoring_Base_Prep.ipynb",
    "/Workspace/ai_tool_migrated/ai_tool_Amount_Models_Monitoring/notebooks/"
    "Users/ujjwal.jain@navi.com/Amount_Models_Monitoring/"
    "Model_Monitoring_Base_Prep.ipynb",
)

OLD_BLOCK = '''# Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)
ds_proxy_dump = spark.table("default.dsproxy.complete_meta_dump")
spark.conf.set("spark.sql.files.ignoreCorruptFiles", "true")  # Workload-specific fix aligned with the manually tested notebook'''

OLD_EXPORTED_BLOCK = '''ds_proxy_dump = spark.table("dsproxy.complete_meta_dump")
spark.conf.set("spark.sql.files.ignoreCorruptFiles", "true")  # Workload-specific fix aligned with the manually tested notebook'''

NEW_BLOCK = '''# Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)
spark.conf.set("spark.sql.files.ignoreCorruptFiles", "true")

# Workload-specific performance fix: dsproxy is partitioned by hourly datetime
# strings (YYYY-MM-DD_HH). Limit the scan to this run's requested dates instead
# of evaluating the full historical table. This replaces the obsolete fixed-hour
# filter while retaining every hour for each date in date_list.
_dsproxy_date_prefixes = [f"{d[:4]}-{d[4:6]}-{d[6:8]}" for d in date_list]
if not _dsproxy_date_prefixes:
    raise ValueError("date_list must contain at least one YYYYMMDD date")
_dsproxy_date_filter = " OR ".join(
    f"datetime LIKE '{prefix}%'"
    for prefix in _dsproxy_date_prefixes
)
ds_proxy_dump = spark.table("default.dsproxy.complete_meta_dump").filter(
    _dsproxy_date_filter
)'''

NEW_EXPORTED_BLOCK = NEW_BLOCK.replace(
    '# Oracle tool modification: table refs tagged to default catalog/schema (AIDP requires 3-part: catalog.schema.table)\n',
    '',
).replace('spark.table("default.dsproxy.complete_meta_dump")',
          'spark.table("dsproxy.complete_meta_dump")')


def patch_notebook(notebook: dict) -> tuple[dict, int]:
    updated = copy.deepcopy(notebook)
    changed = 0
    for cell in updated.get("cells", []):
        source = source_text(cell)
        if NEW_BLOCK in source or NEW_EXPORTED_BLOCK in source:
            continue
        if OLD_BLOCK in source:
            set_source(cell, source.replace(OLD_BLOCK, NEW_BLOCK, 1))
            changed += 1
        elif OLD_EXPORTED_BLOCK in source:
            set_source(
                cell,
                source.replace(OLD_EXPORTED_BLOCK, NEW_EXPORTED_BLOCK, 1),
            )
            changed += 1
    return updated, changed


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--apply", action="store_true")
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    result = []
    for path in NOTEBOOK_PATHS:
        original = download_notebook(session, path)
        updated, changed = patch_notebook(original)
        item = {"path": path, "changed_cells": changed, "applied": False}
        if args.apply and changed:
            backup = path.replace(".ipynb", f".before_dsproxy_date_filter_{stamp}.ipynb")
            upload_notebook(session, backup, original)
            upload_notebook(session, path, updated)
            verified, verify_changed = patch_notebook(download_notebook(session, path))
            del verified
            if verify_changed != 0:
                raise RuntimeError(f"Uploaded notebook did not verify: {path}")
            item.update({"applied": True, "backup": backup})
        result.append(item)
    print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
