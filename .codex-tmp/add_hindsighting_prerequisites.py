#!/usr/bin/env python3
"""Add documented and executable Hindsighting cluster prerequisite checks."""

from __future__ import annotations

import hashlib
import json
import sys
from datetime import datetime, timezone
from pathlib import Path

import requests


CODEX_ROOT = Path(r"C:\Users\Param\MyData\NAVI\CODEX")
sys.path[:0] = [str(CODEX_ROOT / "aidp-helpers"), str(CODEX_ROOT)]

from create_gpu_emh_dl_cluster import CONFIG, OciSigner  # noqa: E402
from create_latest_migration_runbook import download_notebook, upload_notebook  # noqa: E402


RUNBOOK = "/Workspace/testing/param/MIGRATION_RUNBOOK_hindsighting.ipynb"
EXPORTED_NOTEBOOK = (
    "/Workspace/ai_tool_exported/notebooks/Users/sameer.vadiraj@navi.com/"
    ".bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/"
    "Hindsighting_raw_data_generation.ipynb"
)
MANUAL_DATE_LINE = (
    'date_list = ["2025-09-28"]#, "2026-02-11", "2026-03-01"] '
    '#dates hardcoded manually by Oracle'
)


def source_text(cell: dict) -> str:
    source = cell.get("source", [])
    return "".join(source) if isinstance(source, list) else str(source)


def set_source(cell: dict, text: str) -> None:
    cell["source"] = [text]
    cell["outputs"] = []
    cell["execution_count"] = None


def semantic_digest(notebook: dict) -> str:
    cells = [
        {"cell_type": cell.get("cell_type"), "source": source_text(cell)}
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(cells, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


def patch_exported_notebook(notebook: dict) -> dict:
    """Apply the approved Oracle date override to visible cell 10 (index 9)."""
    cells = notebook.get("cells", [])
    if len(cells) <= 9:
        raise RuntimeError(f"Exported notebook has only {len(cells)} cells")
    original = source_text(cells[9]).strip()
    allowed = {
        "date_list = base[date_col].unique().tolist()",
        MANUAL_DATE_LINE,
    }
    if original not in allowed:
        raise RuntimeError(
            "Visible cell 10 is not the expected date_list assignment; refusing "
            f"to overwrite it: {original!r}"
        )
    set_source(cells[9], MANUAL_DATE_LINE)
    return notebook


def patch_notebook(notebook: dict) -> dict:
    cells = notebook.get("cells", [])
    if len(cells) < 20:
        raise RuntimeError(f"Unexpected runbook shape: {len(cells)} cells")

    prerequisite_markdown = """## 1. Validate Hindsighting cluster prerequisites

The preflight prints and validates these requirements before conversion.

### Required JARs

- `Spark_Decrypt_UDF_1.0.2_Final.jar`
- `uw_ds_decryptor_1.0_SNAPSHOT_all.jar`
- `spark_eventlistener_1.0.4.jar`
- `hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar`
- `scala-logging_2.12-3.9.5.jar`

Every JAR must report `INSTALLED` or `RESOLVED`. `INSTALL_ON_RESTART` means the
file is staged but is not yet loaded; restart the cluster before conversion.

### Required workspace libraries and Python packages

- `default_requirements.txt`: `anthropic`, `oci`, `websocket-client`,
  `requests`, `nbformat`, `numpy==1.26.4`, `pyarrow==12.0.1`,
  `pandas==2.2.3`
- `job_requirements.txt`: `boto3`
- `aidp_compat-0.5.6-py3-none-any.whl`

The runtime probe imports every package and verifies the pinned
NumPy/PyArrow/pandas versions.

### Runtime and Spark configuration

- Architecture: ARM driver and workers
- Spark `3.5.0`, Java `17.0.12`, Scala `2.12.18`
- `spark.sql.execution.arrow.pyspark.enabled=false`
- `spark.sql.execution.arrow.pyspark.fallback.enabled=true`
- `spark.serializer=org.apache.spark.serializer.KryoSerializer`
- `spark.kryoserializer.buffer.max=512m`
- `spark.sql.parquet.enableVectorizedReader=true`
- `spark.sql.execution.arrow.maxRecordsPerBatch=50000`
- `spark.sql.shuffle.partitions=2048`
- `spark.sql.adaptive.advisoryPartitionSizeInBytes=64m`
- `spark.sql.files.maxPartitionBytes=512m`
- `spark.sql.autoBroadcastJoinThreshold=200m`
- driver/executor memory overhead factor `0.1`

The Step 5 preflight fails before conversion if any mandatory item differs.
"""
    set_source(cells[3], prerequisite_markdown)

    config = source_text(cells[2])
    anchor = 'ARROW_CONFIG_VALUE = "false"\n'
    if anchor not in config:
        raise RuntimeError("Arrow config anchor not found")
    additions = '''ARROW_CONFIG_VALUE = "false"

# Hindsighting cluster prerequisites. Step 5 validates these before conversion.
EXPECTED_RUNTIME_VERSIONS = {
    "spark": "3.5.0",
    "java": "17.0.12",
    "scala": "2.12.18",
    "pandas": "2.2.3",
    "numpy": "1.26.4",
    "pyarrow": "12.0.1",
}
REQUIRED_SPARK_CONFIG = {
    "spark.sql.execution.arrow.pyspark.enabled": "false",
    "spark.sql.execution.arrow.pyspark.fallback.enabled": "true",
    "spark.serializer": "org.apache.spark.serializer.KryoSerializer",
    "spark.kryoserializer.buffer.max": "512m",
    "spark.sql.parquet.enableVectorizedReader": "true",
    "spark.sql.execution.arrow.maxRecordsPerBatch": "50000",
    "spark.sql.shuffle.partitions": "2048",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes": "64m",
    "spark.sql.files.maxPartitionBytes": "512m",
    "spark.sql.autoBroadcastJoinThreshold": "200m",
    "spark.driver.memoryOverheadFactor": "0.1",
    "spark.executor.memoryOverheadFactor": "0.1",
}
REQUIRED_JARS = {
    "Spark_Decrypt_UDF_1.0.2_Final.jar",
    "uw_ds_decryptor_1.0_SNAPSHOT_all.jar",
    "spark_eventlistener_1.0.4.jar",
    "hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
    "scala-logging_2.12-3.9.5.jar",
}
REQUIRED_WORKSPACE_LIBRARIES = {
    "default_requirements.txt",
    "job_requirements.txt",
    "aidp_compat-0.5.6-py3-none-any.whl",
}
EXPORTED_HINDSIGHTING_NOTEBOOK = "/Workspace/ai_tool_exported/notebooks/Users/sameer.vadiraj@navi.com/.bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/Hindsighting_raw_data_generation.ipynb"
MANUAL_DATE_LINE = 'date_list = ["2025-09-28"]#, "2026-02-11", "2026-03-01"] #dates hardcoded manually by Oracle'
'''
    config = config.replace(anchor, additions, 1)

    function_anchor = '\n\ndef resolve_created_cluster_key(job_key):\n'
    if function_anchor not in config:
        raise RuntimeError("Cluster helper insertion anchor not found")
    helper = r'''

def verify_hindsighting_cluster_prerequisites(cluster_id):
    """Validate attached libraries and important Spark configuration."""
    detail = get_cluster(cluster_id)
    runtime = detail.get("clusterRuntimeConfig") or {}
    spark_version = str(runtime.get("sparkVersion") or "")
    if spark_version != EXPECTED_RUNTIME_VERSIONS["spark"]:
        raise RuntimeError(
            f"Spark version mismatch: expected {EXPECTED_RUNTIME_VERSIONS['spark']}, "
            f"found {spark_version!r}"
        )

    actual_conf = runtime.get("sparkAdvancedConfigurations") or {}
    config_errors = {
        key: {"expected": expected, "actual": actual_conf.get(key)}
        for key, expected in REQUIRED_SPARK_CONFIG.items()
        if str(actual_conf.get(key, "")).lower() != str(expected).lower()
    }
    if config_errors:
        raise RuntimeError(f"Spark configuration validation failed: {config_errors}")

    requests, api, signer = aidp_api_context()
    response = requests.get(
        f"{api}/clusters/{cluster_id}/libraries", auth=signer, timeout=60
    )
    response.raise_for_status()
    items = response.json().get("items", []) or []
    by_name = {
        os.path.basename(item.get("path") or item.get("name") or ""): item
        for item in items
    }
    required = REQUIRED_JARS | REQUIRED_WORKSPACE_LIBRARIES
    missing = sorted(required - set(by_name))
    not_loaded = {
        name: by_name[name].get("status")
        for name in sorted(required & set(by_name))
        if by_name[name].get("status") not in {"INSTALLED", "RESOLVED"}
    }
    if missing or not_loaded:
        raise RuntimeError(
            "Cluster library validation failed. "
            f"Missing={missing}; not loaded={not_loaded}. "
            "INSTALL_ON_RESTART requires a full cluster restart."
        )

    print("Validated JARs:")
    for name in sorted(REQUIRED_JARS):
        print(f"  {name}: {by_name[name].get('status')}")
    print("Validated workspace libraries:")
    for name in sorted(REQUIRED_WORKSPACE_LIBRARIES):
        print(f"  {name}: {by_name[name].get('status')}")
    print("Validated Spark configuration:")
    for key, expected in REQUIRED_SPARK_CONFIG.items():
        print(f"  {key}={expected}")


def runtime_validation_code():
    """Code executed inside the target cluster to prove runtime compatibility."""
    expected_json = json.dumps(EXPECTED_RUNTIME_VERSIONS, sort_keys=True)
    return f"""\
import anthropic
import boto3
import nbformat
import numpy as np
import oci
import pandas as pd
import pyarrow
import requests
import websocket
import aidp_compat
import json

expected = json.loads({expected_json!r})
actual = {{
    "spark": spark.version,
    "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
    "scala": spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
    "pandas": pd.__version__,
    "numpy": np.__version__,
    "pyarrow": pyarrow.__version__,
}}
if actual != expected:
    raise RuntimeError(f"Runtime version mismatch: expected={{expected}}, actual={{actual}}")
print("Runtime versions validated:", actual)
print("Python imports validated: anthropic, boto3, nbformat, numpy, oci, pandas, pyarrow, requests, websocket, aidp_compat")
"""


def apply_exported_notebook_manual_overrides():
    """Idempotently apply the approved Oracle date override to visible cell 10."""
    with open(EXPORTED_HINDSIGHTING_NOTEBOOK, encoding="utf-8") as handle:
        notebook = json.load(handle)
    cells = notebook.get("cells", [])
    if len(cells) <= 9:
        raise RuntimeError(f"Exported notebook has only {len(cells)} cells")
    source = cells[9].get("source", [])
    current = ("".join(source) if isinstance(source, list) else str(source)).strip()
    allowed = {"date_list = base[date_col].unique().tolist()", MANUAL_DATE_LINE}
    if current not in allowed:
        raise RuntimeError(
            "Visible cell 10 is not the expected date_list assignment; "
            f"refusing to overwrite it: {current!r}"
        )
    if current == MANUAL_DATE_LINE:
        print("Exported notebook visible cell 10 already contains the Oracle date override.")
        return
    backup = EXPORTED_HINDSIGHTING_NOTEBOOK.replace(
        ".ipynb", ".before_oracle_date_override.ipynb"
    )
    if not os.path.exists(backup):
        import shutil
        shutil.copy2(EXPORTED_HINDSIGHTING_NOTEBOOK, backup)
        print("Created exported notebook backup:", backup)
    cells[9]["source"] = [MANUAL_DATE_LINE]
    cells[9]["outputs"] = []
    cells[9]["execution_count"] = None
    with open(EXPORTED_HINDSIGHTING_NOTEBOOK, "w", encoding="utf-8") as handle:
        json.dump(notebook, handle, ensure_ascii=False, indent=1)
    print("Applied Oracle date override to exported notebook visible cell 10:")
    print(" ", MANUAL_DATE_LINE)
'''
    config = config.replace(function_anchor, helper + function_anchor, 1)
    set_source(cells[2], config)

    preflight = source_text(cells[4])
    print_anchor = 'print("Step 1 preflight passed.")\n'
    if print_anchor not in preflight:
        raise RuntimeError("Step 1 print anchor not found")
    preflight = preflight.replace(
        print_anchor,
        'print("Required JARs:", *sorted(REQUIRED_JARS), sep="\\n  ")\n'
        'print("Required workspace libraries:", *sorted(REQUIRED_WORKSPACE_LIBRARIES), sep="\\n  ")\n'
        'print("Required Python/runtime versions:", EXPECTED_RUNTIME_VERSIONS)\n'
        'print("Required Spark configuration:", json.dumps(REQUIRED_SPARK_CONFIG, indent=2))\n'
        + print_anchor,
        1,
    )
    set_source(cells[4], preflight)

    step5 = source_text(cells[13])
    step5_anchor = 'start_cluster(CLUSTER_ID)\nverify_arm_arrow_cluster(CLUSTER_ID)\n'
    if step5_anchor not in step5:
        raise RuntimeError("Step 5 cluster validation anchor not found")
    step5 = step5.replace(
        step5_anchor,
        'apply_exported_notebook_manual_overrides()\n'
        + step5_anchor
        + 'verify_hindsighting_cluster_prerequisites(CLUSTER_ID)\n'
        + 'run_command(\n'
        + '    [\n'
        + '        f"{SCRIPTS}/aidp_executor.py",\n'
        + '        "--cluster", CLUSTER_ID,\n'
        + '        "--profile", OCI_PROFILE,\n'
        + '        "--lake", LAKE_OCID,\n'
        + '        "--workspace", WORKSPACE_ID,\n'
        + '        "--code", runtime_validation_code(),\n'
        + '    ],\n'
        + '    "Step 5 - validate JARs, Python libraries, and runtime versions",\n'
        + ')\n',
        1,
    )
    set_source(cells[13], step5)

    step3 = source_text(cells[9])
    if not step3.startswith("dag_args = ["):
        raise RuntimeError("Step 3 DAG cell has an unexpected shape")
    step3 = "apply_exported_notebook_manual_overrides()\n\n" + step3
    set_source(cells[9], step3)

    joined = "\n".join(source_text(cell) for cell in cells)
    required_markers = (
        "Spark_Decrypt_UDF_1.0.2_Final.jar",
        "uw_ds_decryptor_1.0_SNAPSHOT_all.jar",
        "spark_eventlistener_1.0.4.jar",
        "numpy==1.26.4",
        "pyarrow==12.0.1",
        "pandas==2.2.3",
        '"spark.sql.execution.arrow.pyspark.enabled": "false"',
        "verify_hindsighting_cluster_prerequisites(CLUSTER_ID)",
        "runtime_validation_code()",
        "apply_exported_notebook_manual_overrides()",
        MANUAL_DATE_LINE,
    )
    missing_markers = [marker for marker in required_markers if marker not in joined]
    if missing_markers:
        raise RuntimeError(f"Runbook validation markers missing: {missing_markers}")
    return notebook


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, RUNBOOK)
    updated = patch_notebook(json.loads(json.dumps(original)))
    exported_original = download_notebook(session, EXPORTED_NOTEBOOK)
    exported_updated = patch_exported_notebook(
        json.loads(json.dumps(exported_original))
    )

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_prerequisite_check_{stamp}.ipynb")
    exported_backup = EXPORTED_NOTEBOOK.replace(
        ".ipynb", f".before_oracle_date_override_{stamp}.ipynb"
    )
    upload_notebook(session, backup, original)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(original):
        raise RuntimeError("Backup source verification failed")

    upload_notebook(session, exported_backup, exported_original)
    if semantic_digest(download_notebook(session, exported_backup)) != semantic_digest(exported_original):
        raise RuntimeError("Exported notebook backup verification failed")
    upload_notebook(session, EXPORTED_NOTEBOOK, exported_updated)
    if semantic_digest(download_notebook(session, EXPORTED_NOTEBOOK)) != semantic_digest(exported_updated):
        raise RuntimeError("Exported notebook date override verification failed")

    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Updated runbook source verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "exported_notebook": EXPORTED_NOTEBOOK,
        "exported_notebook_backup": exported_backup,
        "visible_cell_10": MANUAL_DATE_LINE,
        "required_jars": sorted({
            "Spark_Decrypt_UDF_1.0.2_Final.jar",
            "uw_ds_decryptor_1.0_SNAPSHOT_all.jar",
            "spark_eventlistener_1.0.4.jar",
            "hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
            "scala-logging_2.12-3.9.5.jar",
        }),
        "runtime_versions_checked": True,
        "spark_configuration_checked": True,
        "shared_engine_modified": False,
        "verified_sha256": semantic_digest(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
