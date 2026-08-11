#!/usr/bin/env python3
"""Publish a simple full E2E-preparation Hindsighting migration runbook."""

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


def md(source: str) -> dict:
    return {"cell_type": "markdown", "metadata": {}, "source": [source]}


def code(source: str) -> dict:
    return {
        "cell_type": "code",
        "execution_count": None,
        "metadata": {"type": "python"},
        "outputs": [],
        "source": [source],
    }


def digest(notebook: dict) -> str:
    value = [
        (cell.get("cell_type"), "".join(cell.get("source", [])))
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(value, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


CONFIG_CELL = r'''import glob
import json
import os
import subprocess
import sys
import time

# Fixed Hindsighting values. No timestamps are used in workflow, cluster, or output names.
CODE_BASE = "/Workspace/testing/param/AI_TOOL"
SCRIPTS = f"{CODE_BASE}/scripts"
DBX_JOB_ID = "675015083556904"
PREFIX = "ai_tool_hindsighting"
MIGRATION_NAME = "ai_tool_Hindsighting_raw_data_generation"

DBX_PROXY = "pilot-job-migration-vnic.compute.apm1paidpntlcom.oraclevcn.com:8080"
TARGET_BASE = "/Workspace/ai_tool_exported"
OUTPUT_BASE = "/Workspace/ai_tool_migrated"
REPORT_DIR = f"{CODE_BASE}/reports"
EXPORT_REPORT_DIR = f"{REPORT_DIR}/dbx_export"
MANIFEST = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_manifest.json"
DATA_REPORT = f"{REPORT_DIR}/dbx_job_{DBX_JOB_ID}_data_check.json"

LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
OCI_PROFILE = "DEFAULT"
OCI_CONFIG = "/Workspace/testing/param/CONFIG/navi_config"

EXPORTED_NOTEBOOK = "/Workspace/ai_tool_exported/notebooks/Users/sameer.vadiraj@navi.com/.bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/Hindsighting_raw_data_generation.ipynb"
MIGRATED_NOTEBOOK = f"{OUTPUT_BASE}/{MIGRATION_NAME}/notebooks/Users/sameer.vadiraj@navi.com/.bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/Hindsighting_raw_data_generation.ipynb"
REGISTRY = f"{OUTPUT_BASE}/{MIGRATION_NAME}/migration_registry.json"

PARAM_OVERRIDES = {
    "corp_analytics_databricks_table_name": "hs_24_nov_2025",
    "decision_id_cad_created_at_path": "/Volumes/default/default/dbfs/FileStore/ishit/ace_repeat_unpaid_dues_data_nov24_only_did.csv",
    "output_path": "/Volumes/default/default/dbfs/FileStore/sameerk/hindsighting_automation/hindsighting_raw_data_csv/hs_24_nov_2025.csv",
}

REQUIRED_JARS = {
    "Spark_Decrypt_UDF_1.0.2_Final.jar",
    "uw_ds_decryptor_1.0_SNAPSHOT_all.jar",
    "spark_eventlistener_1.0.4.jar",
    "hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar",
    "scala-logging_2.12-3.9.5.jar",
}
REQUIRED_PRECONVERSION_LIBRARIES = {"default_requirements.txt"}
REQUIRED_FINAL_LIBRARIES = {
    "default_requirements.txt",
    "job_requirements.txt",
    "aidp_compat-0.5.6-py3-none-any.whl",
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

JOB_KEY = ""
SOURCE_WORKFLOW_NAME = ""
CLUSTER_ID = ""

os.environ["DBX_PROXY"] = DBX_PROXY
os.environ["OCI_CONFIG"] = OCI_CONFIG
os.environ["OCI_CONFIG_FILE"] = OCI_CONFIG
os.environ["PYTHONIOENCODING"] = "utf-8"

required_paths = [
    OCI_CONFIG,
    f"{CODE_BASE}/dbx_export/__main__.py",
    f"{SCRIPTS}/aidp_executor.py",
    f"{SCRIPTS}/build_dag_from_workflow.py",
    f"{SCRIPTS}/check_data_availability_for_workflow.py",
    f"{SCRIPTS}/job_migrate_from_workflow.py",
    f"{SCRIPTS}/clone_workflow.py",
]
missing_paths = [path for path in required_paths if not os.path.exists(path)]
if missing_paths:
    raise FileNotFoundError("Missing required files:\n" + "\n".join(missing_paths))
if not os.environ.get("ANTHROPIC_API_KEY"):
    raise RuntimeError("ANTHROPIC_API_KEY is unavailable; configure it and restart the session")

print("Configuration validated")
print("Fixed prefix:", PREFIX)
print("Fixed migration output:", MIGRATION_NAME)
print("Parameters:", json.dumps(PARAM_OVERRIDES, indent=2))
'''


EXTRACT_CELL = r'''# Extract the Databricks job and create or reuse its fixed-name ARM workflow/cluster.
export_command = [
    sys.executable, "-u", "-m", "dbx_export",
    "--job-id", DBX_JOB_ID,
    "--dbx-proxy", DBX_PROXY,
    "--target-base", TARGET_BASE,
    "--prefix", PREFIX,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
    "--oci-config-path", OCI_CONFIG,
    "--report-dir", EXPORT_REPORT_DIR,
    "--strict", "--strict-deps", "--overwrite",
]
print("$", " ".join(export_command))
export_result = subprocess.run(export_command, cwd=CODE_BASE)
if export_result.returncode not in {0, 12}:
    raise RuntimeError(f"Extraction failed with exit code {export_result.returncode}")
if export_result.returncode == 12:
    print("WARNING: extraction reported an optional-file warning; validating the report")

reports = glob.glob(f"{EXPORT_REPORT_DIR}/export_dbx_job_{DBX_JOB_ID}_*.json")
if not reports:
    raise FileNotFoundError(f"No extraction report found for Databricks job {DBX_JOB_ID}")
latest_report = max(reports, key=os.path.getmtime)
with open(latest_report, encoding="utf-8") as handle:
    export_report = json.load(handle)
jobs = export_report.get("jobs") or []
root = next(
    (item for item in jobs if str(item.get("dbx_job_id")) == DBX_JOB_ID),
    jobs[0] if jobs else None,
)
if not root or not root.get("aidp_workflow_key"):
    raise RuntimeError(f"Extraction report has no workflow key: {latest_report}")
SOURCE_WORKFLOW_NAME = root["aidp_workflow_name"]
JOB_KEY = root["aidp_workflow_key"]

if SCRIPTS not in sys.path:
    sys.path.insert(0, SCRIPTS)
from aidp_executor import REGION_MAP, get_oci_signer
region = REGION_MAP.get(LAKE_OCID.split(".")[3], "ap-mumbai-1")
api = f"https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{LAKE_OCID}/workspaces/{WORKSPACE_ID}"
_, signer = get_oci_signer(OCI_PROFILE)

job_response = __import__("requests").get(f"{api}/jobs/{JOB_KEY}", auth=signer, timeout=60)
job_response.raise_for_status()
job_detail = job_response.json()
cluster_keys = {
    item.get("clusterKey")
    for item in (job_detail.get("jobClusters") or [])
    if item.get("clusterKey")
}
cluster_keys.update(
    (task.get("cluster") or {}).get("clusterKey")
    for task in (job_detail.get("tasks") or [])
    if (task.get("cluster") or {}).get("clusterKey")
)
if len(cluster_keys) != 1:
    raise RuntimeError(f"Expected one workflow cluster; found {sorted(cluster_keys)}")
CLUSTER_ID = next(iter(cluster_keys))

print("Extraction report:", latest_report)
print("Source workflow:", SOURCE_WORKFLOW_NAME, JOB_KEY)
print("Workflow cluster:", CLUSTER_ID)
'''


OVERRIDE_CELL = r'''# Apply the approved Oracle date override after every extraction.
MANUAL_DATE_LINE = 'date_list = ["2025-09-28"]#, "2026-02-11", "2026-03-01"] #dates hardcoded manually by Oracle'
with open(EXPORTED_NOTEBOOK, encoding="utf-8") as handle:
    exported = json.load(handle)
if len(exported.get("cells", [])) <= 9:
    raise RuntimeError("Exported notebook does not contain visible Cell 10")
source = exported["cells"][9].get("source", [])
current = ("".join(source) if isinstance(source, list) else str(source)).strip()
if current not in {"date_list = base[date_col].unique().tolist()", MANUAL_DATE_LINE}:
    raise RuntimeError(f"Unexpected Cell 10 content: {current!r}")
exported["cells"][9]["source"] = [MANUAL_DATE_LINE]
exported["cells"][9]["outputs"] = []
exported["cells"][9]["execution_count"] = None
with open(EXPORTED_NOTEBOOK, "w", encoding="utf-8") as handle:
    json.dump(exported, handle, ensure_ascii=False, indent=1)
print("Exported notebook Cell 10:", MANUAL_DATE_LINE)
'''


VALIDATE_CELL = r"""# Start and validate the extracted ARM cluster.
cluster_url = f"{api}/clusters/{CLUSTER_ID}"
cluster_response = __import__("requests").get(cluster_url, auth=signer, timeout=60)
cluster_response.raise_for_status()
cluster = cluster_response.json()
state = str(cluster.get("state") or cluster.get("lifecycleState") or "UNKNOWN").upper()
if state == "STOPPED":
    start_response = __import__("requests").post(
        f"{cluster_url}/actions/start", auth=signer, json={}, timeout=120
    )
    if start_response.status_code not in {200, 201, 202, 204, 409}:
        raise RuntimeError(f"Cluster start failed: HTTP {start_response.status_code}: {start_response.text[:500]}")

deadline = time.monotonic() + 2400
while True:
    cluster_response = __import__("requests").get(cluster_url, auth=signer, timeout=60)
    cluster_response.raise_for_status()
    cluster = cluster_response.json()
    state = str(cluster.get("state") or cluster.get("lifecycleState") or "UNKNOWN").upper()
    print("Cluster state:", state)
    if state == "ACTIVE":
        break
    if state == "FAILED" or time.monotonic() >= deadline:
        raise RuntimeError(f"Cluster did not become ACTIVE; state={state}")
    time.sleep(10)

driver_shape = (cluster.get("driverConfig") or {}).get("driverShape") or ""
worker_shape = (cluster.get("workerConfig") or {}).get("workerShape") or ""
runtime = cluster.get("clusterRuntimeConfig") or {}
spark_version = str(runtime.get("sparkVersion") or "")
spark_conf = runtime.get("sparkAdvancedConfigurations") or {}
if not driver_shape.startswith("arm.") or not worker_shape.startswith("arm."):
    raise RuntimeError(f"Expected ARM shapes; driver={driver_shape}, worker={worker_shape}")
if spark_version != "3.5.0":
    raise RuntimeError(f"Expected Spark 3.5.0; found {spark_version!r}")
config_errors = {
    key: {"expected": expected, "actual": spark_conf.get(key)}
    for key, expected in REQUIRED_SPARK_CONFIG.items()
    if str(spark_conf.get(key, "")).lower() != expected.lower()
}
if config_errors:
    raise RuntimeError(f"Spark configuration validation failed: {config_errors}")

libraries_response = __import__("requests").get(
    f"{cluster_url}/libraries", auth=signer, timeout=60
)
libraries_response.raise_for_status()
library_items = libraries_response.json().get("items", []) or []
libraries = {
    os.path.basename(item.get("path") or item.get("name") or ""): item
    for item in library_items
}
required_before_conversion = REQUIRED_JARS | REQUIRED_PRECONVERSION_LIBRARIES
missing = sorted(required_before_conversion - set(libraries))
not_loaded = {
    name: libraries[name].get("status")
    for name in sorted(required_before_conversion & set(libraries))
    if libraries[name].get("status") not in {"INSTALLED", "RESOLVED"}
}
if missing or not_loaded:
    raise RuntimeError(
        f"Cluster library validation failed: missing={missing}, not_loaded={not_loaded}. "
        "INSTALL_ON_RESTART requires a full cluster restart."
    )

runtime_probe = r'''
import anthropic, boto3, nbformat, numpy as np, oci, pandas as pd, pyarrow, requests, websocket
actual = {
    "spark": spark.version,
    "java": spark.sparkContext._jvm.java.lang.System.getProperty("java.version"),
    "scala": spark.sparkContext._jvm.scala.util.Properties.versionNumberString(),
    "pandas": pd.__version__,
    "numpy": np.__version__,
    "pyarrow": pyarrow.__version__,
}
expected = {
    "spark": "3.5.0", "java": "17.0.12", "scala": "2.12.18",
    "pandas": "2.2.3", "numpy": "1.26.4", "pyarrow": "12.0.1",
}
if actual != expected:
    raise RuntimeError(f"Runtime version mismatch: expected={expected}, actual={actual}")
print("Runtime versions validated:", actual)
'''
probe_command = [
    sys.executable, "-u", f"{SCRIPTS}/aidp_executor.py",
    "--cluster", CLUSTER_ID,
    "--profile", OCI_PROFILE,
    "--lake", LAKE_OCID,
    "--workspace", WORKSPACE_ID,
    "--code", runtime_probe,
]
subprocess.run(probe_command, cwd=CODE_BASE, check=True)

print("Validated cluster:", cluster.get("displayName"), CLUSTER_ID)
print("Validated JARs:", *sorted(REQUIRED_JARS), sep="\n  ")
print("Validated Spark configuration:", json.dumps(REQUIRED_SPARK_CONFIG, indent=2))
"""


DAG_CELL = r'''# Build a fresh DAG from the extracted fixed-name workflow.
dag_command = [
    sys.executable, "-u", f"{SCRIPTS}/build_dag_from_workflow.py",
    "--job-key", JOB_KEY,
    "--job-name", MIGRATION_NAME,
    "--cluster", CLUSTER_ID,
    "--output", MANIFEST,
    "--target-base", TARGET_BASE,
    "--source-base", TARGET_BASE,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
]
print("$", " ".join(dag_command))
subprocess.run(dag_command, cwd=CODE_BASE, check=True)
if not os.path.exists(MANIFEST):
    raise FileNotFoundError(f"DAG manifest was not created: {MANIFEST}")
print("DAG manifest:", MANIFEST)
'''


DATA_CELL = r'''# Check data availability before spending conversion time.
data_command = [
    sys.executable, "-u", f"{SCRIPTS}/check_data_availability_for_workflow.py",
    "--manifest", MANIFEST,
    "--cluster", CLUSTER_ID,
    "--output", DATA_REPORT,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
]
print("$", " ".join(data_command))
subprocess.run(data_command, cwd=CODE_BASE, check=True)
print("Data report:", DATA_REPORT)
'''


CONVERT_CELL = r'''# Force conversion and execution of every notebook into the fixed target folder.
convert_command = [
    sys.executable, "-u", f"{SCRIPTS}/job_migrate_from_workflow.py",
    "--job-key", JOB_KEY,
    "--job-name", MIGRATION_NAME,
    "--manifest", MANIFEST,
    "--cluster", CLUSTER_ID,
    "--output-base", OUTPUT_BASE,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
    "--oci-config-path", OCI_CONFIG,
    "--no-skip-migrated",
]
for key, value in PARAM_OVERRIDES.items():
    convert_command += ["--param", f"{key}={value}"]
print("$", " ".join(convert_command))
subprocess.run(convert_command, cwd=CODE_BASE, check=True)
if not os.path.exists(MIGRATED_NOTEBOOK) or not os.path.exists(REGISTRY):
    raise FileNotFoundError(
        f"Conversion output missing: notebook={MIGRATED_NOTEBOOK}, registry={REGISTRY}"
    )

# Final library artifacts are installed/generated by the conversion engine.
libraries_response = __import__("requests").get(
    f"{api}/clusters/{CLUSTER_ID}/libraries", auth=signer, timeout=60
)
libraries_response.raise_for_status()
final_items = libraries_response.json().get("items", []) or []
final_libraries = {
    os.path.basename(item.get("path") or item.get("name") or ""): item.get("status")
    for item in final_items
}
missing_final = sorted(REQUIRED_FINAL_LIBRARIES - set(final_libraries))
if missing_final:
    raise RuntimeError(f"Post-conversion libraries are missing: {missing_final}")
print("Fresh migrated notebook:", MIGRATED_NOTEBOOK)
print("Final libraries:", {name: final_libraries[name] for name in sorted(REQUIRED_FINAL_LIBRARIES)})
'''


CLONE_CELL = r'''# Create or update the fixed-name cloned workflow and carry all parameters.
clone_command = [
    sys.executable, "-u", f"{SCRIPTS}/clone_workflow.py",
    "--job-key", JOB_KEY,
    "--registry", REGISTRY,
    "--lake-ocid", LAKE_OCID,
    "--workspace-id", WORKSPACE_ID,
    "--oci-profile", OCI_PROFILE,
]
for key, value in PARAM_OVERRIDES.items():
    clone_command += ["--param", f"{key}={value}"]
print("$", " ".join(clone_command))
subprocess.run(clone_command, cwd=CODE_BASE, check=True)
print("FULL MIGRATION PASS")
print("Source workflow:", SOURCE_WORKFLOW_NAME, JOB_KEY)
print("Cluster:", CLUSTER_ID)
print("Migrated notebook:", MIGRATED_NOTEBOOK)
print("Clone name:", f"clone_{SOURCE_WORKFLOW_NAME}")
print("Parameters:", json.dumps(PARAM_OVERRIDES, indent=2))
'''


def build(existing: dict) -> dict:
    updated = json.loads(json.dumps(existing))
    updated["cells"] = [
        md("""# Hindsighting — full fixed-name migration

Click **Run All**. The runbook executes the complete flow without timestamped
names or manual handoffs:

1. Extract the Databricks job and create/reuse its fixed-name ARM cluster.
2. Apply the approved Oracle date override to exported Cell 10.
3. Start and validate the cluster, JARs, libraries, runtime, and Spark settings.
4. Build the DAG.
5. Check data availability.
6. Force a fresh conversion.
7. Create or update the cloned workflow with all three parameters.

The shared `AI_TOOL` engine is not modified by this runbook.
"""),
        md("## 0. Fixed configuration\n"), code(CONFIG_CELL),
        md("## 1. Extract job and create/reuse the ARM cluster\n"), code(EXTRACT_CELL),
        md("## 2. Apply the exported notebook Cell 10 override\n"), code(OVERRIDE_CELL),
        md("""## 3. Validate cluster prerequisites

JARs: Spark Decrypt UDF 1.0.2, UW decryptor 1.0, event listener 1.0.4,
Hudi Spark 3.5 bundle 0.15.0, and Scala Logging 3.9.5.

Python/runtime: default requirements, then pandas 2.2.3, NumPy 1.26.4,
PyArrow 12.0.1, Spark 3.5.0, Java 17.0.12, and Scala 2.12.18.
The conversion stage additionally verifies `job_requirements.txt` (`boto3`)
and `aidp_compat` 0.5.6.
"""), code(VALIDATE_CELL),
        md("## 4. Build the DAG\n"), code(DAG_CELL),
        md("## 5. Check data availability\n"), code(DATA_CELL),
        md("## 6. Force fresh conversion\n"), code(CONVERT_CELL),
        md("## 7. Create or update the cloned workflow\n"), code(CLONE_CELL),
    ]
    return updated


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, RUNBOOK)
    updated = build(original)
    for index, cell in enumerate(updated["cells"]):
        if cell.get("cell_type") == "code":
            compile("".join(cell.get("source", [])), f"<cell-{index}>", "exec")
    if any("def " in "".join(cell.get("source", [])) for cell in updated["cells"]):
        raise RuntimeError("Operator notebook unexpectedly contains helper functions")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_full_simple_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    if digest(download_notebook(session, backup)) != digest(original):
        raise RuntimeError("Backup verification failed")
    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if digest(verified) != digest(updated):
        raise RuntimeError("Runbook read-back verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "cells": len(verified.get("cells", [])),
        "helper_functions": 0,
        "flow": ["extract", "cluster", "validate", "dag", "data", "convert", "clone"],
        "timestamped_names": False,
        "run_mode": "Run All",
        "shared_engine_modified": False,
        "verified_sha256": digest(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
