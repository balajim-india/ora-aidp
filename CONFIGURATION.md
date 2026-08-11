# AIDP Migration Compute - Configuration Guide

This document describes the exact configuration needed for an AIDP compute cluster
to run migrated Navi Databricks notebooks.

## Confirmed AIDP Runtime Environment

| Component | Version |
|-----------|---------|
| Python | 3.11.13 |
| Spark | 3.5.0 |
| Scala | 2.12.18 |
| Java | 17.0.12 (GraalVM) |
| OS | Linux (Red Hat 8.5 kernel) |
| Total JARs on classpath | 361 (after migration library install) |

## 1. Installing Libraries on a Compute Cluster

**Use the AIDP cluster libraries API.** This is the only supported method for adding
JARs and pip packages to a compute cluster. Runtime loading does NOT work:

| Method | Works? | Notes |
|--------|--------|-------|
| `PATCH /clusters/{id}/libraries` | **YES** | Proper AIDP API. JARs available after cluster restart. |
| `spark.conf.set("spark.jars", ...)` | NO | `[CANNOT_MODIFY_CONFIG]` - spark.jars is immutable |
| `sc.addJar()` | NO | Method does not exist on AIDP's SparkContext |
| `spark._jsc.addJar()` | NO | Runs without error but classes are NOT loadable |
| Copy to `/aidp/libraries/java/jars/` | PARTIAL | Directory is writable but glob evaluated at startup only |

### API: Install Libraries

```
PATCH https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{lakeOcid}/workspaces/{workspaceId}/clusters/{clusterId}/libraries

Body:
{
  "items": [
    {"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": "/Workspace/path/to/file.jar"},
    {"operation": "INSTALL", "type": "WORKSPACE_FILE", "path": "/Workspace/path/to/requirements.txt"}
  ]
}
```

### API: Check Library Status

```
GET https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{lakeOcid}/workspaces/{workspaceId}/clusters/{clusterId}/libraries
```

Status values: `PENDING` -> `RESOLVING` -> `INSTALL_ON_RESTART` -> `INSTALLED`

### Automated Script

```bash
# Install all migration dependencies on a cluster
python3 scripts/install_cluster_libraries.py --cluster <cluster_id>

# Check install status
python3 scripts/install_cluster_libraries.py --cluster <cluster_id> --status
```

## 2. JARs Required

All JARs are uploaded to `/Workspace/migration-dependencies/jars/` and installed via the
cluster libraries API.

### JAR Test Results (verified 2026-03-22 on cluster `2ff36c98`)

All 8 JARs were installed, loaded, and class-tested on the migration cluster:

| JAR | Classes Tested | Result |
|-----|---------------|--------|
| `hudi-spark3.5-bundle_2.12-0.15.0-3975ca4.jar` | `DataSourceReadOptions`, `HoodieSparkUtils`, Hudi format registration | **PASS** |
| `spade_assembly_1_5_5-b5620.jar` | `com.navi.datascience.spade.Constants`, `GenerateSmsVars` | **PASS** |
| `featurelibrary-1.7.7-assembly.jar` | `ConcurrentFLHandler`, `ConcurrentDerivedFeaturesHandler` | **PASS** |
| `upifeatures-1.0.1-assembly.jar` | `com.navi.datascience.upi.UpiHandler` | **PASS** |
| `sms_parser_assembly.jar` | `SMSParser`, `ExtractFeatures` | **PASS** |
| `uw-ds-decryptor-1.0-SNAPSHOT-all.jar` | `UwDsEncryptor`, `DPUdfRegistrar` | **PASS** |
| `Spark_Decrypt_UDF_1.0.2_Final.jar` | (loaded via classpath scan) | **PASS** |
| `scala-logging_2.12-3.9.5.jar` | `com.typesafe.scalalogging.Logger` | **PASS** |

Additional tests passed:
- Delta Lake `DeltaTable` class importable (Python + JVM)
- Spark UDF registration and execution
- Spark SQL temp table creation and querying
- All 9 expected JARs confirmed on classpath (361 total)

### Run the test suite

```bash
python3 scripts/test_jar_functionality.py --cluster <cluster_id>
```

### Pre-installed (already on classpath, no action needed)

| Library | JARs |
|---------|------|
| Delta Lake 3.2.0 | `delta-spark_2.12-3.2.0.jar`, `delta-storage-3.2.0.jar`, `delta-contribs_2.12-3.2.0.jar` |
| Delta Sharing | `delta-sharing-client_2.12-1.2.5.jar`, `delta-sharing-spark_2.12-1.2.5.jar` |
| Apache Avro | `spark-avro_2.12-3.5.0.jar`, `avro-1.11.4.jar` |
| OCI HDFS Connector | Loaded internally (`BmcFilesystem`, resource principal auth) |

### DO NOT USE

| JAR | Reason |
|-----|--------|
| `DO_NOT_USE_hudi_spark_bundle_2_12_0_8_0.jar` | Old Hudi version, conflicts with Spark 3.5 |
| `spade_assembly_1_4_4.jar` | Corrupt/empty file |
| `spark-cassandra-connector_2.13-3.5.1.jar` | Scala 2.13 - incompatible with Spark 3.5/Scala 2.12 |

## 3. Python Packages

### Pre-installed on AIDP

| Package | Version |
|---------|---------|
| pyspark | 3.5.0 |
| pandas | 2.3.3 |
| numpy | 2.4.2 |
| requests | 2.32.5 |
| oci | 2.167.3 |
| nbformat | 5.10.4 |
| ray | 2.54.0 |
| slack_sdk | installed |
| boto3 | 1.42.57 |
| delta | installed |
| IPython | installed |

### Additional packages via default_requirements.txt

The `default_requirements.txt` at `/Workspace/migration-dependencies/default_requirements.txt`
is installed via the cluster libraries API. It contains only the migration-tool's own
Python deps (anthropic, oci, websocket-client, requests, nbformat, plus the pinned
numpy/pyarrow/pandas triad for `.toPandas()` compatibility).

Per-job runtime deps (matplotlib, scikit-learn, xgboost, joblib, etc.) are handled
separately: `scripts/cluster_lifecycle.py` discovers missing imports at migrate time
and appends them to `<job_output_path>/job_requirements.txt`, which is then installed
via the same cluster libraries API. This keeps every cluster's package set aligned
to what its migrated jobs actually import.

**Note:** The AIDP cluster has no outbound internet access. Pip packages are installed
through AIDP's internal package resolution (the cluster libraries API handles this).
Direct `pip install` from notebooks will fail with DNS resolution errors.

## 4. AIDP Compatibility Layer (aidp_compat)

Drop-in replacement for Databricks-specific APIs:

| Module | Replaces | Description |
|--------|----------|-------------|
| `dbutils.fs` | `dbutils.fs` | File operations via Hadoop FS (OCI Object Storage) |
| `dbutils.secrets` | `dbutils.secrets` | Secret management via OCI Vault (resource principal auth) |
| `dbutils.widgets` | `dbutils.widgets` | Notebook parameters via env vars |
| `dbutils.notebook` | `dbutils.notebook` | Notebook execution via `exec()` (proven on AIDP) |
| `dbutils.jobs` | `dbutils.jobs` | Task values via file-based store |
| `display()` | Databricks `display()` | Smart DataFrame/plot display |
| `sql()` | `%sql` magic | Execute SQL and display results |
| `translate_path()` | N/A | DBFS/S3/mount path translation to OCI |

Usage in migrated notebooks:
```python
from aidp_compat import dbutils, display, displayHTML, sql, translate_path
```

## 5. Network Requirements

| Service | Endpoint | Notebooks | Outbound Access |
|---------|----------|-----------|-----------------|
| OCI Object Storage | `objectstorage.ap-mumbai-1.oraclecloud.com` | Most notebooks | Available (resource principal) |
| Slack | `hooks.slack.com`, `slack.com/api` | ~57 monitoring notebooks | Needs verification |
| MLflow | Customer-specific tracking URI | ~76 notebooks | Needs verification |
| Kafka | Customer-specific brokers | ~15 streaming notebooks | Needs verification |
| JDBC databases | Customer-specific endpoints | ~130 notebooks | Needs verification |
| Databricks (cross-cloud) | Navi Databricks workspace URLs | ~20 orchestration notebooks | Needs verification |
| PyPI (pip install) | pypi.org | N/A | **NOT available** - use cluster libraries API |

## 6. Key Platform Constraints

1. `spark.jars` is **immutable** at runtime - JARs must be installed via cluster libraries API
2. `sc.addJar()` does not exist on AIDP's SparkContext
3. `/Workspace` is a local filesystem (not DBFS) - direct file access works
4. OCI Object Storage uses resource principal auth (`fs.oci.client.auth.resourceprincipal=true`)
5. SparkSession is pre-initialized as `spark`, SparkContext as `sc`
6. No outbound internet - pip packages must go through cluster libraries API
7. `/Workspace` files cannot have permissions changed (`chmod` returns `Operation not permitted`)
8. Hadoop FS is available via Spark JVM (`spark._jvm.org.apache.hadoop.fs.FileSystem`)
9. OCI HDFS connector (`BmcFilesystem`) is available for `oci://` scheme

## 7. Cluster Setup - Step by Step

### For a new migration testing cluster:

```bash
# 1. Provision baseline deps on the cluster (writes default_requirements.txt,
#    copies baseline JARs, installs pip packages, deploys copy_jars.sh).
python3 scripts/setup_migration_cluster.py --cluster <cluster_id>

# 2. (Optional) Re-attach baseline libraries to an existing cluster without
#    re-running the setup steps.
python3 scripts/install_cluster_libraries.py --cluster <cluster_id>

# 3. Check status (wait for INSTALL_ON_RESTART)
python3 scripts/install_cluster_libraries.py --cluster <cluster_id> --status

# 4. Restart the cluster (via AIDP UI or API)

# 5. Verify JAR functionality after restart
python3 scripts/test_jar_functionality.py --cluster <cluster_id>

# 6. Validate migrated notebooks
python3 scripts/validate_and_fix.py migrated/path/to/notebook.ipynb \
    --cluster <cluster_id> --max-retries 5
```

### Current Migration Testing Cluster

```
Cluster ID: 2ff36c98-8ff5-47ae-8191-9b401b341d89
Workspace:  e186bf66-f1d4-4f2f-9523-7be9cd714982
Lake OCID:  ocid1.aidataplatform.oc1.ap-mumbai-1.amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq
Region:     ap-mumbai-1
OCI Profile: NAVI
Status:     Libraries installed, JARs verified (2026-03-22)
```

## 8. Testing a Migrated Notebook

```bash
# Execute arbitrary code on the cluster
python3 scripts/aidp_executor.py \
    --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89 \
    --code "print(spark.version)"

# Validate a single notebook (read-only mode, skips writes/notifications)
python3 scripts/validate_and_fix.py migrated/path/to/notebook.ipynb \
    --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89

# Batch validate
python3 scripts/validate_and_fix.py \
    --batch reports/migrated_for_validation.json \
    --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89

# Test all JAR functionality
python3 scripts/test_jar_functionality.py \
    --cluster 2ff36c98-8ff5-47ae-8191-9b401b341d89
```

## 9. Migration Statistics (as of 2026-03-22)

| Metric | Value |
|--------|-------|
| Total notebooks on AIDP | 1,862 |
| Downloaded | 1,696 |
| Deep analyzed (Claude Opus 4.8) | 1,190 |
| Migrated (with MIGRATION.md) | 712+ (in progress) |
| Validated on cluster | 10 (45 cells OK, 0 failures) |
| Estimated migration effort | 12,475 hours (~6.2 person-years) |
| Notebooks runnable as-is | 76 (6.4%) |
| CRITICAL complexity | 299 (25%) |
| HIGH complexity | 563 (47%) |
| MEDIUM complexity | 190 (16%) |
| LOW complexity | 103 (9%) |

## 10. Tools Reference

| Script | Purpose |
|--------|---------|
| `scripts/enumerate_and_download.py` | Download all notebooks from AIDP workspace |
| `scripts/deep_analyze_notebook.py` | Claude Opus 4.8 per-notebook deep analysis |
| `scripts/migrate_all.py` | Claude-powered migration with MIGRATION.md per notebook |
| `scripts/validate_and_fix.py` | Execute on cluster, auto-fix failures (Sonnet 1-2, Opus 3-5) |
| `scripts/aidp_executor.py` | Execute code/notebooks on AIDP cluster via WebSocket |
| `scripts/install_cluster_libraries.py` | Install JARs and pip packages via AIDP API |
| `scripts/test_jar_functionality.py` | Verify all JARs are loaded and classes accessible |
| `scripts/analyze_jars.py` | Download and analyze JARs for Spark 3.5 compatibility |
| `scripts/consolidate_reports.py` | Aggregate all analysis reports into migration plan |
| `scripts/setup_migration_cluster.py` | Provision baseline deps on a cluster (writes default_requirements.txt, copies baseline JARs, installs pip) |

## 11. Migration Behavior Flags (environment variables)

The migrator applies a few **deterministic** source rewrites while migrating a cell.
Two of them change runtime semantics or the physical plan, so each is gated by an
environment variable with three modes:

- `apply` — perform the rewrite.
- `report` — log what it *would* rewrite, but leave the code unchanged (dry-run/audit).
- `off` — disable the rewrite entirely.

Set them when launching the migrator, e.g.:

```bash
# Keep the original raise-on-missing-config behavior for this run
AIDP_CONFIG_FALLBACK=off ./run_migration.sh --jobs MyJob
```

| Env var | Default | What it does | Why it's a knob |
|---------|---------|--------------|-----------------|
| `AIDP_CONFIG_FALLBACK` | `apply` | Adds `fallback=None` to `configparser` `.get/.getint/.getfloat/.getboolean` calls that lack it, so a missing Databricks `config.ini` (DBX secrets configs aren't staged on AIDP) returns `None` instead of raising `NoOptionError`/`NoSectionError` and sending Opus into a long fix grind. Strictly scoped to `ConfigParser()`-family objects created in the **same cell** — never touches `dict.get` / `os.environ.get` / `requests.get`. | It changes `raise` → `None`. Harmless when those values feed only disabled Databricks-side paths (PAT, base URL, Slack tokens — the common case; a genuinely-required value still surfaces as a `None` error downstream). Use `off` for a notebook where a missing config value must fail loudly; `report` to audit which calls it would touch first. |
| `AIDP_CROSSJOIN_BROADCAST` | `report` | Wraps a small literal/inline dimension DataFrame in `F.broadcast(...)` (with `.coalesce(1)`) to avoid a cartesian `crossJoin` blowup. Result-identical (a physical-plan hint only); guarded so it never fires on a large or read-derived frame. | Performance-only. Defaults to `report` (logs a recommendation without changing code); set `apply` to actually perform the rewrite. |

Both rewrites are **idempotent**, safe on unparseable input (return the source
unchanged), and log every applied/would-apply change to the run log
(`config-fallback APPLIED: ...`, `crossjoin-broadcast REPORT-ONLY (would apply): ...`)
so the edit stays auditable.
