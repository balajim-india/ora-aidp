#!/usr/bin/env python3
"""Replace the live Hindsighting runbook with a minimal conversion-only flow."""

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


def semantic_digest(notebook: dict) -> str:
    cells = [
        {
            "cell_type": cell.get("cell_type"),
            "source": "".join(cell.get("source", [])),
        }
        for cell in notebook.get("cells", [])
    ]
    return hashlib.sha256(
        json.dumps(cells, sort_keys=True, ensure_ascii=False).encode("utf-8")
    ).hexdigest()


CONFIG_CELL = r'''import json
import os
import subprocess
import sys
import time

# Fixed Hindsighting migration values. No timestamped names are generated.
CODE_BASE = "/Workspace/testing/param/AI_TOOL"
SCRIPTS = f"{CODE_BASE}/scripts"
JOB_KEY = "6ff5388a-6c3e-438b-8e50-1d51a92eaaad"
JOB_NAME = "ai_tool_Hindsighting_raw_data_generation"
CLUSTER_ID = "148e5a49-e85f-43d2-bc67-7beb23dcc6a2"
MANIFEST = f"{CODE_BASE}/reports/dbx_job_675015083556904_manifest.json"
OUTPUT_BASE = "/Workspace/ai_tool_migrated"
LAKE_OCID = "ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
OCI_PROFILE = "DEFAULT"
OCI_CONFIG = "/Workspace/testing/param/CONFIG/navi_config"

EXPORTED_NOTEBOOK = "/Workspace/ai_tool_exported/notebooks/Users/sameer.vadiraj@navi.com/.bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/Hindsighting_raw_data_generation.ipynb"
MIGRATED_NOTEBOOK = f"{OUTPUT_BASE}/{JOB_NAME}/notebooks/Users/sameer.vadiraj@navi.com/.bundle/Databricks_Windsurf/dev/files/Hindsighting_Automation/Hindsighting_raw_data_generation.ipynb"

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
REQUIRED_LIBRARIES = {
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

os.environ["OCI_CONFIG"] = OCI_CONFIG
os.environ["OCI_CONFIG_FILE"] = OCI_CONFIG
os.environ["PYTHONIOENCODING"] = "utf-8"

print("Configuration loaded")
print("Target notebook:", MIGRATED_NOTEBOOK)
print("Parameters:", json.dumps(PARAM_OVERRIDES, indent=2))
'''


SOURCE_OVERRIDE_CELL = r'''# Apply the approved Oracle date override to visible Cell 10 (index 9).
MANUAL_DATE_LINE = 'date_list = ["2025-09-28"]#, "2026-02-11", "2026-03-01"] #dates hardcoded manually by Oracle'

with open(EXPORTED_NOTEBOOK, encoding="utf-8") as handle:
    exported = json.load(handle)

if len(exported.get("cells", [])) <= 9:
    raise RuntimeError("Exported notebook does not contain visible Cell 10")

source = exported["cells"][9].get("source", [])
current = ("".join(source) if isinstance(source, list) else str(source)).strip()
allowed = {"date_list = base[date_col].unique().tolist()", MANUAL_DATE_LINE}
if current not in allowed:
    raise RuntimeError(f"Unexpected visible Cell 10 content: {current!r}")

if current != MANUAL_DATE_LINE:
    backup = EXPORTED_NOTEBOOK.replace(".ipynb", ".before_oracle_date_override.ipynb")
    if not os.path.exists(backup):
        import shutil
        shutil.copy2(EXPORTED_NOTEBOOK, backup)
    exported["cells"][9]["source"] = [MANUAL_DATE_LINE]
    exported["cells"][9]["outputs"] = []
    exported["cells"][9]["execution_count"] = None
    with open(EXPORTED_NOTEBOOK, "w", encoding="utf-8") as handle:
        json.dump(exported, handle, ensure_ascii=False, indent=1)

print("Exported notebook Cell 10:", MANUAL_DATE_LINE)
'''


VALIDATION_CELL = r"""# Start the fixed ARM cluster and validate JARs, libraries, runtime, and Spark config.
if SCRIPTS not in sys.path:
    sys.path.insert(0, SCRIPTS)
from aidp_executor import REGION_MAP, get_oci_signer

region = REGION_MAP.get(LAKE_OCID.split(".")[3], "ap-mumbai-1")
api = f"https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{LAKE_OCID}/workspaces/{WORKSPACE_ID}"
_, signer = get_oci_signer(OCI_PROFILE)

cluster_url = f"{api}/clusters/{CLUSTER_ID}"
response = __import__("requests").get(cluster_url, auth=signer, timeout=60)
response.raise_for_status()
cluster = response.json()
state = str(cluster.get("state") or cluster.get("lifecycleState") or "UNKNOWN").upper()

if state == "STOPPED":
    started = __import__("requests").post(
        f"{cluster_url}/actions/start", auth=signer, json={}, timeout=120
    )
    if started.status_code not in {200, 201, 202, 204, 409}:
        raise RuntimeError(f"Cluster start failed: HTTP {started.status_code}: {started.text[:500]}")

deadline = time.monotonic() + 2400
while True:
    response = __import__("requests").get(cluster_url, auth=signer, timeout=60)
    response.raise_for_status()
    cluster = response.json()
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
required_files = REQUIRED_JARS | REQUIRED_LIBRARIES
missing = sorted(required_files - set(libraries))
not_loaded = {
    name: libraries[name].get("status")
    for name in sorted(required_files & set(libraries))
    if libraries[name].get("status") not in {"INSTALLED", "RESOLVED"}
}
if missing or not_loaded:
    raise RuntimeError(
        f"Library validation failed: missing={missing}, not_loaded={not_loaded}. "
        "INSTALL_ON_RESTART requires a full cluster restart."
    )

runtime_probe = r'''
import anthropic, boto3, nbformat, numpy as np, oci, pandas as pd, pyarrow, requests, websocket, aidp_compat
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

print("Validated JARs:", *sorted(REQUIRED_JARS), sep="\n  ")
print("Validated libraries:", *sorted(REQUIRED_LIBRARIES), sep="\n  ")
print("Validated Spark configuration:", json.dumps(REQUIRED_SPARK_CONFIG, indent=2))
"""


CONVERSION_CELL = r'''# Force a fresh conversion into the fixed target folder.
if not os.path.exists(MANIFEST):
    raise FileNotFoundError(f"Manifest not found: {MANIFEST}")
if not os.environ.get("ANTHROPIC_API_KEY"):
    raise RuntimeError("ANTHROPIC_API_KEY is unavailable; configure it and restart the session")

command = [
    sys.executable, "-u", f"{SCRIPTS}/job_migrate_from_workflow.py",
    "--job-key", JOB_KEY,
    "--job-name", JOB_NAME,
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
    command += ["--param", f"{key}={value}"]

print("Running fresh Hindsighting conversion")
print("$", " ".join(command))
subprocess.run(command, cwd=CODE_BASE, check=True)

if not os.path.exists(MIGRATED_NOTEBOOK):
    raise FileNotFoundError(f"Conversion completed but target notebook is missing: {MIGRATED_NOTEBOOK}")
print("PASS — fresh migrated notebook:", MIGRATED_NOTEBOOK)
'''


def build_notebook(existing: dict) -> dict:
    updated = json.loads(json.dumps(existing))
    updated["cells"] = [
        md("""# Hindsighting — fresh conversion only

Run **Run All**. This notebook performs only the four operations required for a
fresh Hindsighting conversion. It does not export Databricks content, create a
new cluster, clone a workflow, or trigger E2E.

1. Load fixed configuration and parameters.
2. Apply the approved Oracle date override to exported notebook Cell 10.
3. Start and validate the fixed ARM cluster, JARs, libraries, and Spark runtime.
4. Force-convert to the fixed migrated notebook path.

No timestamped names are generated and the shared migration engine is unchanged.
"""),
        md("## 1. Fixed configuration\n"),
        code(CONFIG_CELL),
        md("## 2. Apply exported notebook Cell 10 override\n"),
        code(SOURCE_OVERRIDE_CELL),
        md("""## 3. Validate the ARM cluster

Required JARs: Spark Decrypt UDF, UW decryptor, Spark event listener, Hudi 0.15,
and Scala Logging 3.9.5. Required Python artifacts: default requirements,
job requirements (`boto3`), and `aidp_compat` 0.5.6. The cell also verifies
Spark 3.5.0, Java 17.0.12, Scala 2.12.18, pandas 2.2.3, NumPy 1.26.4,
PyArrow 12.0.1, ARM shapes, and the listed Spark settings.
"""),
        code(VALIDATION_CELL),
        md("## 4. Force fresh conversion\n"),
        code(CONVERSION_CELL),
    ]
    return updated


def main() -> None:
    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    original = download_notebook(session, RUNBOOK)
    updated = build_notebook(original)

    for index, cell in enumerate(updated["cells"]):
        if cell.get("cell_type") == "code":
            compile("".join(cell.get("source", [])), f"<cell-{index}>", "exec")
    if any("def " in "".join(cell.get("source", [])) for cell in updated["cells"]):
        raise RuntimeError("Minimal runbook unexpectedly contains a helper function")

    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    backup = RUNBOOK.replace(".ipynb", f".before_minimal_{stamp}.ipynb")
    upload_notebook(session, backup, original)
    if semantic_digest(download_notebook(session, backup)) != semantic_digest(original):
        raise RuntimeError("Backup verification failed")

    upload_notebook(session, RUNBOOK, updated)
    verified = download_notebook(session, RUNBOOK)
    if semantic_digest(verified) != semantic_digest(updated):
        raise RuntimeError("Minimal runbook read-back verification failed")

    print(json.dumps({
        "runbook": RUNBOOK,
        "backup": backup,
        "cells_before": len(original.get("cells", [])),
        "cells_after": len(verified.get("cells", [])),
        "helper_functions": 0,
        "run_mode": "Run All",
        "shared_engine_modified": False,
        "verified_sha256": semantic_digest(verified),
    }, indent=2))


if __name__ == "__main__":
    main()
