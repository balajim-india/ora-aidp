"""DBX cluster spec → AIDP cluster payload.

Slim port of the reference notebook's databricks_jobcluster_to_aidp (cell 69)
plus extraction of libraries and init-script references. The actual library
fetch and AIDP upload happen elsewhere — this module produces:

  - the AIDP cluster create payload (displayName, driver/worker, spark cfg)
  - a list of artifact references (init scripts, libraries) that need to be
    uploaded to <target_base> and then translated to AIDP-side paths
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Tuple

from . import sanitizer
from .node_type_catalog import ShapeResolution, format_mapping_log_line, resolve_shape

# ─── BEGIN: recommended-spark-config (baked into every AIDP cluster we create) ─
# Introduced 2026-07-20 for Navi migration.
#
# These Spark configs are known-good defaults for AIDP-side Spark performance
# and PyArrow-based .toPandas() on OCI object storage. Without them, migrated
# notebooks that use .toPandas() (or read heavy OCI parquet) run 10-100x slower
# and hit WS idle-timeout during long silent cells.
#
# Merge policy: DBX-provided spark_conf values from the source cluster spec
# take precedence over these defaults — we only fill missing keys. Reference
# below matches the working "performance_arm_Sigmoid_Monitoring_cluster" tuning.
#
# Consumers:
#   - convert_dbx_cluster() (below) — bakes into every new-cluster payload.
#   - scripts/job_migrate_from_workflow.py pre-flight — warns if any missing
#     from the target execution cluster (opt-out warning only, no PATCH).
#
# To revert this feature entirely:
#   1. Delete this constant + the "merge recommended defaults" block in
#      convert_dbx_cluster() (search for the matching END marker).
#   2. Remove the pre-flight import + call in job_migrate_from_workflow.py
#      (search for matching markers there).
RECOMMENDED_SPARK_CONFIG: Dict[str, str] = {
    "spark.sql.execution.arrow.pyspark.enabled":               "true",
    "spark.sql.execution.arrow.pyspark.fallback.enabled":      "true",
    "spark.sql.execution.arrow.maxRecordsPerBatch":            "50000",
    "spark.executor.memoryOverheadFactor":                     "0.2",
    "spark.driver.memoryOverheadFactor":                       "0.2",
    "spark.kryoserializer.buffer.max":                         "512m",
    "spark.serializer":                                        "org.apache.spark.serializer.KryoSerializer",
    "spark.sql.shuffle.partitions":                            "2048",
    "spark.sql.files.maxPartitionBytes":                       "512m",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes":         "64m",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize":  "8m",
    "spark.sql.autoBroadcastJoinThreshold":                    "200m",
    "spark.sql.parquet.enableVectorizedReader":                "true",
    "spark.sql.manifest.file.commit.protocol.enabled":         "true",
    "spark.hadoop.fs.oci.io.read.ahead":                       "true",
    "spark.hadoop.fs.oci.io.read.ahead.blocksize":             "33554432",
    "spark.hadoop.fs.oci.io.read.ahead.blockcount":            "16",
    "spark.hadoop.fs.oci.io.read.ahead.numthreads":            "48",
    "spark.hadoop.fs.oci.client.jersey.default.connector.enabled": "true",
    "spark.hadoop.fs.oci.caching.object.parquet.enabled":      "true",
    "spark.hadoop.fs.oci.caching.object.metadata.enabled":     "true",
}
# ─── END: recommended-spark-config ────────────────────────────────────────────

# DBX runtime paths that don't exist on AIDP. Init script lines that reference
# these get commented out — the JAR/file install becomes the AIDP libraries
# API's job; /dbfs/* operations have no AIDP equivalent and must be reviewed
# manually by the user.
_DBX_RUNTIME_PREFIXES = ("/databricks/", "/dbfs/")


# Matches absolute /Workspace/... paths pointing at artifact files referenced
# inside an init script (or any other shell-style content). Used to discover
# JARs/wheels that the init script depends on but that aren't listed in the
# DBX job's libraries[] array.
#
# Three alternations handle: double-quoted paths (may contain spaces),
# single-quoted paths, and bare paths (no whitespace).
_ARTIFACT_EXTS = r"(?:jar|whl|egg|zip|tar\.gz|so)"
_ARTIFACT_PATH_RE = re.compile(
    r'"(/Workspace/[^"]+?\.' + _ARTIFACT_EXTS + r')"'
    r"|'(/Workspace/[^']+?\." + _ARTIFACT_EXTS + r")'"
    r"|(/Workspace/[^\s'\"<>;|&]+?\." + _ARTIFACT_EXTS + r")(?![A-Za-z0-9])",
    re.IGNORECASE,
)


def find_artifact_refs_in_script(content: str) -> List[str]:
    """Return distinct /Workspace/... artifact paths referenced in a script."""
    if not content:
        return []
    seen, out = set(), []
    for m in _ARTIFACT_PATH_RE.finditer(content):
        # One of three groups matched (double-quoted, single-quoted, bare).
        p = m.group(1) or m.group(2) or m.group(3)
        if p and p not in seen:
            seen.add(p)
            out.append(p)
    return out


def rewrite_init_script(
    content: str,
    workspace_uri_to_aidp_path: Dict[str, str],
) -> Tuple[str, List[Tuple[str, str]]]:
    """Rewrite an init script's content so it works on AIDP.

    Two transformations:
      1. Every /Workspace/... artifact path that we've exported to AIDP is
         replaced with its AIDP destination (so `cp <source>` finds the file).
      2. Any line that still references a DBX runtime path (e.g. /databricks/)
         is commented out — those paths don't exist on AIDP and would error.
         The JAR/artifact those lines were trying to install is registered
         via the AIDP cluster libraries API by the orchestrator, so the copy
         is redundant on AIDP anyway.

    Returns (new_content, replacements) where replacements is a list of
    (old, new) tuples for logging.
    """
    # (1) source artifact paths
    out = content
    replacements: List[Tuple[str, str]] = []
    for old_path, new_path in workspace_uri_to_aidp_path.items():
        if old_path in out:
            out = out.replace(old_path, new_path)
            replacements.append((old_path, new_path))

    # (2) comment out lines that still reference DBX-only runtime paths.
    new_lines: List[str] = []
    commented = 0
    surviving_logical = 0       # non-shebang, non-blank, non-comment, not-commented-out
    for line in out.split("\n"):
        stripped = line.lstrip()
        # Skip blanks, plain comments, shebangs.
        if not stripped or stripped.startswith("#"):
            new_lines.append(line)
            continue
        if any(p in line for p in _DBX_RUNTIME_PREFIXES):
            new_lines.append(
                f"# [dbx_export] disabled — DBX runtime path; install via AIDP libraries API: {line}"
            )
            commented += 1
        else:
            new_lines.append(line)
            surviving_logical += 1
    if commented:
        replacements.append((f"<commented out {commented} DBX runtime line(s)>", "# [dbx_export] ..."))

    became_no_op = commented > 0 and surviving_logical == 0
    partial_export = commented > 0 and surviving_logical > 0
    return "\n".join(new_lines), replacements, became_no_op, partial_export

# Every DBX node_type_id flows through node_type_catalog.resolve_shape() which
# picks arm.generic / amd.generic / intel.generic / gpu.a10 based on the DBX
# node's architecture family, with a documented AMD fallback for unknowns.
# See dbx_export/node_type_catalog.py for the catalog + resolution rules.
AIDP_SPARK_VERSION = "3.5.0"

# ─── Spark conf / env-var filter ─────────────────────────────────────
#
# DBX clusters carry conf and env-var entries that don't make sense (and
# typically break) on AIDP because they reference resources only DBX has:
# DBX-bundled Python, S3 buckets, DBFS paths, DBX JARs, Azure/GCP/S3-specific
# hadoop configs, custom listener classes whose JARs we haven't exported, etc.
# We drop anything matching the patterns below and report what was dropped.

# Env-var keys to drop outright.
_DROP_ENV_KEYS = {
    "PYSPARK_PYTHON",          # /databricks/python3/bin/python3 — wrong on AIDP
    "PYSPARK_DRIVER_PYTHON",
}

# Spark properties AIDP reserves for internal use. Overriding any of them fails
# the cluster create with SPARK_CONFIGURATION_PROPERTY_RESERVED — the platform
# (not the user) sets these, but a DBX cluster spec often carries them. Matched
# by exact key (case-insensitive) and dropped. AIDP reports reserved props one
# at a time, so extend this set if the create rejects another one.
# NOTE: keys are stored LOWERCASED so membership tests can use `k.lower()`.
# (Canonical Spark casing is e.g. `spark.submit.deployMode`; lowercase here is
# intentional for matching, not the real property name.)
_RESERVED_CONF_KEYS = {
    "spark.master",
    "spark.submit.deploymode",
    "spark.app.id",
    "spark.driver.host",
    "spark.driver.port",
    "spark.driver.bindaddress",
    "spark.executor.id",
    # DBX Maven/Ivy install controls — AIDP reserves these because Maven
    # package install goes through the cluster-libraries API instead. Empirical:
    # spark.jars.packages proven reserved (SPARK_CONFIGURATION_PROPERTY_RESERVED
    # observed 2026-07-24). The rest of the family are added together because
    # they are pointless without spark.jars.packages and typically paired.
    "spark.jars.packages",
    "spark.jars.repositories",
    "spark.jars.ivysettings",
    "spark.jars.excludes",
}

# Substrings matched (case-insensitive) against Spark conf keys.
_DROP_CONF_KEY_SUBSTRINGS = (
    "databricks",
    "fs.s3",                   # spark.hadoop.fs.s3a.*, fs.s3n.*, etc.
    "fs.aws",
    "kinesis",
    "redshift",
    "azure", "abfs", "wasb",
    "fs.gs", "fs.gcs",
    "queryexecutionlistener",  # spark.sql.queryExecutionListeners
    "extralisteners",          # spark.extraListeners
)

# Substrings matched against conf/env VALUES (paths that don't exist on AIDP).
_DROP_VALUE_SUBSTRINGS = (
    "/databricks/",
    "dbfs:/",
    "s3://", "s3a://", "s3n://",
    "com.databricks.",
)

# Spark conf keys that AIDP rejects unless the value is a positive integer.
# DBX specs sometimes carry non-integer values here (e.g. "auto", ""), which
# fail cluster creation with HTTP 400.
_POSITIVE_INT_CONF_KEYS = {
    "spark.sql.shuffle.partitions",
    "spark.default.parallelism",
}

# Non-integer values on the keys above that express "let Spark size partitions
# dynamically". Rather than DROP them (which discards the adaptive-partitioning
# intent and can cause 3–5× regressions / OOM on skewed data), we TRANSLATE the
# intent to AIDP's platform-native Adaptive Query Execution. This preserves the
# customer's tuning on the target platform instead of silently losing it.
_ADAPTIVE_INTENT_VALUES = {"auto", "adaptive", "dynamic"}
_ADAPTIVE_QUERY_EXEC_CONF: Dict[str, str] = {
    "spark.sql.adaptive.enabled": "true",
    "spark.sql.adaptive.coalescePartitions.enabled": "true",
}


def _filter_spark_dict(
    d: Optional[Dict[str, Any]],
    is_env: bool,
) -> Tuple[Dict[str, Any], List[Tuple[str, Any, str]], List[Tuple[str, Any, str]]]:
    """Drop DBX/cloud-specific entries. Returns (kept, dropped, translated):
    dropped = list of (key, value, reason) for genuinely-removed entries;
    translated = list of (key, value, note) for entries whose intent was
    re-expressed as an AIDP-native equivalent (the replacement confs are
    already merged into `kept`)."""
    kept: Dict[str, Any] = {}
    dropped: List[Tuple[str, Any, str]] = []
    translated: List[Tuple[str, Any, str]] = []
    if not d:
        return kept, dropped, translated
    for k, v in d.items():
        kl = (k or "").lower()
        vl = str(v) if v is not None else ""
        if is_env and k in _DROP_ENV_KEYS:
            dropped.append((k, v, "DBX-specific env var"))
            continue
        if not is_env and kl in _RESERVED_CONF_KEYS:
            dropped.append((k, v, "AIDP-reserved Spark property (internal use)"))
            continue
        if not is_env and any(s in kl for s in _DROP_CONF_KEY_SUBSTRINGS):
            dropped.append((k, v, "DBX/cloud-specific conf key"))
            continue
        if not is_env and kl in _POSITIVE_INT_CONF_KEYS:
            try:
                valid = int(vl.strip()) > 0
            except (ValueError, AttributeError):
                valid = False
            if not valid:
                # Preserve "let Spark decide" intent as AQE instead of dropping.
                if vl.strip().lower() in _ADAPTIVE_INTENT_VALUES:
                    for _ak, _av in _ADAPTIVE_QUERY_EXEC_CONF.items():
                        kept.setdefault(_ak, _av)
                    translated.append((
                        k, v,
                        f"'{vl}' → Adaptive Query Execution "
                        f"({', '.join(_ADAPTIVE_QUERY_EXEC_CONF)})"))
                else:
                    dropped.append((k, v, "non-positive-integer value with no AIDP equivalent"))
                continue
        if any(s in vl for s in _DROP_VALUE_SUBSTRINGS):
            dropped.append((k, v, "value references DBX/cloud path"))
            continue
        kept[k] = v
    return kept, dropped, translated

# Legacy DBX node_type_id table removed 2026-07-24. All types now flow through
# dbx_export/node_type_catalog.py::resolve_shape() which:
#   - preserves architecture family (ARM → arm.generic, Intel → intel.generic,
#     AMD → amd.generic, GPU → gpu.a10) instead of collapsing everything to AMD
#   - preserves exact vCPU / memory from a 54-entry catalog derived from Navi's
#     real compute-usage report
#   - applies the correct OCPU formula per family (ARM: 1:1, x86/GPU: vCPU/2)
#   - falls back with a family-suffix parser for unknown DBX types
#   - flags ambiguous x86-fleet pools (Intel vs AMD undetectable) as WARN


@dataclass
class ClusterConversion:
    """Output of converting a single DBX cluster."""

    aidp_payload: Dict[str, Any]
    dbx_job_cluster_key: Optional[str] = None  # if from job_clusters[]
    init_script_refs: List[str] = field(default_factory=list)   # DBX URIs
    library_refs: List[Dict[str, Any]] = field(default_factory=list)  # raw lib entries
    dropped_conf: List[Tuple[str, Any, str]] = field(default_factory=list)
    dropped_env: List[Tuple[str, Any, str]] = field(default_factory=list)
    # Per-role shape mapping decisions (populated by convert_dbx_cluster). Each
    # entry is a rendered log line describing "DBX <type> (<arch>, N vCPU / M GB)
    # → AIDP <shape> (K OCPU / M GB) [reason]". Consumed by the phase3 create
    # path to print operator-facing log lines and to include in the JSON report.
    shape_mapping_log_lines: List[str] = field(default_factory=list)
    driver_shape_res: Optional[ShapeResolution] = None
    worker_shape_res: Optional[ShapeResolution] = None
    # PR #31: Spark confs whose intent was re-expressed as an AIDP-native
    # equivalent (e.g., 'auto' → AQE), rather than dropped outright.
    translated_conf: List[Tuple[str, Any, str]] = field(default_factory=list)


def _shape_config(res: ShapeResolution) -> Dict[str, int]:
    """AIDP driver/worker ShapeConfig from a resolved catalog entry.
    GPU shapes need a non-zero `gpus` count; CPU shapes get gpus=0."""
    return {
        "ocpus": res.ocpus,
        "gpus": res.gpus,
        "memoryInGBs": res.memory_gb,
    }


def convert_dbx_cluster(
    new_cluster: Dict[str, Any],
    cluster_display_name: str,
    prefix: str = "ai_tool",
    extra_libraries: Optional[List[Dict[str, Any]]] = None,
) -> ClusterConversion:
    """Build the AIDP cluster create payload from a DBX new_cluster spec."""
    autoscale = new_cluster.get("autoscale") or {}
    num_workers = new_cluster.get("num_workers")
    min_workers = autoscale.get("min_workers")
    max_workers = autoscale.get("max_workers") or num_workers or 1
    if not min_workers:
        min_workers = max(1, (max_workers or 1) // 10)

    driver_type = new_cluster.get("driver_node_type_id") or new_cluster.get("node_type_id")
    worker_type = new_cluster.get("node_type_id")

    # Resolve driver + worker shapes via the DBX-node catalog. Each resolution
    # preserves arch family (ARM/Intel/AMD/GPU), exact vCPU/memory when the DBX
    # type is catalogued, and produces a log line describing the decision for
    # the operator to review before running the migrated workflow.
    driver_res = resolve_shape(driver_type)
    worker_res = resolve_shape(worker_type)
    shape_log_lines = [
        format_mapping_log_line("driver", driver_res),
        format_mapping_log_line("worker", worker_res),
    ]

    name = sanitizer.sanitize_cluster_name(cluster_display_name, prefix)

    spark_conf, dropped_conf, translated_conf = _filter_spark_dict(
        new_cluster.get("spark_conf"), is_env=False)
    spark_env, dropped_env, _ = _filter_spark_dict(
        new_cluster.get("spark_env_vars"), is_env=True)

    # ─── BEGIN: recommended-spark-config (merge missing defaults) ─────────
    # Add PyArrow / OCI / KryoSerializer defaults for AIDP-side performance.
    # DBX-provided values take precedence (setdefault only fills missing keys).
    # See RECOMMENDED_SPARK_CONFIG constant at top of module for full rationale
    # and revert instructions.
    for _k, _v in RECOMMENDED_SPARK_CONFIG.items():
        spark_conf.setdefault(_k, _v)
    # ─── END: recommended-spark-config ────────────────────────────────────

    aidp_payload: Dict[str, Any] = {
        "displayName": name,
        "description": f"Exported from DBX cluster: {cluster_display_name}",
        "nodeType": driver_res.aidp_shape,
        "driverConfig": {
            "driverNodeType": driver_res.aidp_shape,
            "driverShape": driver_res.aidp_shape,
            "driverShapeConfig": _shape_config(driver_res),
        },
        "workerConfig": {
            "workerShape": worker_res.aidp_shape,
            "workerShapeConfig": _shape_config(worker_res),
            "minWorkerCount": int(min_workers),
            "maxWorkerCount": int(max_workers),
        },
        # Default auto-termination to 30 min when DBX cluster has none — a
        # freshly-created AIDP cluster from an export sits idle by default
        # (the migrated workflow hasn't been triggered yet); a shorter idle
        # window avoids leaving compute running unattended.
        "autoTerminationMinutes": new_cluster.get("autotermination_minutes", 30),
        "clusterRuntimeConfig": {
            "type": "SPARK",
            "sparkVersion": AIDP_SPARK_VERSION,
            "sparkAdvancedConfigurations": spark_conf,
            "sparkEnvVariables": spark_env,
            "initScripts": [],  # filled in later, after init scripts are uploaded
        },
    }

    # Collect init script refs for later upload/translation.
    init_refs: List[str] = []
    for item in new_cluster.get("init_scripts", []) or []:
        for k in ("workspace", "dbfs", "s3", "abfss", "gcs", "file"):
            ref = item.get(k)
            if ref and isinstance(ref, dict) and ref.get("destination"):
                init_refs.append(ref["destination"])

    library_refs = list(new_cluster.get("libraries", []) or [])
    if extra_libraries:
        library_refs.extend(extra_libraries)

    return ClusterConversion(
        aidp_payload=aidp_payload,
        init_script_refs=init_refs,
        library_refs=library_refs,
        dropped_conf=dropped_conf,
        dropped_env=dropped_env,
        shape_mapping_log_lines=shape_log_lines,
        driver_shape_res=driver_res,
        worker_shape_res=worker_res,
        translated_conf=translated_conf,
    )


def attach_init_scripts(
    cluster_conv: ClusterConversion,
    dbx_uri_to_aidp_path: Dict[str, str],
) -> None:
    """After init scripts are uploaded under <target-base>/init_scripts/,
    rewrite the cluster payload's initScripts[] to point at the AIDP paths.
    Entries we couldn't fetch (external S3, missing) are skipped silently —
    they're recorded in the report.
    """
    items = []
    for uri in cluster_conv.init_script_refs:
        aidp = dbx_uri_to_aidp_path.get(uri)
        if aidp:
            items.append({"destination": aidp})
    cluster_conv.aidp_payload["clusterRuntimeConfig"]["initScripts"] = items


def build_library_install_items(
    library_refs: List[Dict[str, Any]],
    dbx_uri_to_aidp_path: Dict[str, str],
) -> List[Dict[str, Any]]:
    """Translate DBX library entries to AIDP /clusters/{key}/libraries items.

    File-backed libs (jar/whl/egg/requirements) point at the AIDP workspace
    path where we uploaded them. PyPI / Maven entries pass through as remote
    install instructions (AIDP cluster has internet per feedback memory).
    """
    items: List[Dict[str, Any]] = []
    for lib in library_refs:
        if "jar" in lib:
            aidp = dbx_uri_to_aidp_path.get(lib["jar"])
            if aidp:
                items.append({"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": aidp})
        elif "whl" in lib:
            aidp = dbx_uri_to_aidp_path.get(lib["whl"])
            if aidp:
                items.append({"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": aidp})
        elif "egg" in lib:
            aidp = dbx_uri_to_aidp_path.get(lib["egg"])
            if aidp:
                items.append({"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": aidp})
        elif "requirements" in lib:
            aidp = dbx_uri_to_aidp_path.get(lib["requirements"])
            if aidp:
                items.append({"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": aidp})
        elif "pypi" in lib:
            pkg = lib["pypi"].get("package")
            if pkg:
                items.append({"operation": "INSTALL", "type": "PYPI", "package": pkg})
        elif "maven" in lib:
            coord = lib["maven"].get("coordinates")
            if coord:
                items.append({"operation": "INSTALL", "type": "MAVEN", "coordinates": coord})
    return items
