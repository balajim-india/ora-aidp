# Architecture

This repo has **four** related flows. The original two are the foundation; the last
two (catalog migration, acceptance contracts) shipped via PR #18 and PR #19 and
extend the surface area meaningfully.

1. **Exporter flow** (`dbx_export/`): copies Databricks jobs, notebooks, files,
   clusters, and workflow definitions into AIDP without rewriting notebook code.
2. **Migration agent flow** (`scripts/job_migrate.py` + `scripts/agent_migrate.py`):
   reads notebooks already on AIDP, migrates them cell by cell, executes them on
   a live AIDP cluster, asks Claude to verify/fix failures, and uploads final
   artifacts.
3. **Catalog migration toolkit** (`scripts/extract_catalog_databricks.py`,
   `scripts/migrate_catalog.py`, `scripts/catalog_ddl_rewriter.py`): extracts
   Databricks Unity Catalog metadata via UC REST API, transforms the DDL with
   18 documented rewrite rules, and replays `CREATE TABLE` / `CREATE SCHEMA` on
   AIDP — complementary to the notebook migrator for the cross-cloud case where
   AIDP cannot read the source data directly.
4. **Acceptance contract layer** (`scripts/acceptance_contract.py` +
   `scripts/job_migrate.py` hook): optional per-notebook gate that asserts the
   migrated pipeline actually drained (or produced expected output) before the
   migrator declares PASS — catches silent pipeline-stall bugs that look like
   PASS today but leave queues backlogged.

## Migration Overview

```mermaid
flowchart TD
    A["Manifest / Job Input"] --> B["job_migrate.py Orchestrator"]
    B --> C["AIDP Cluster Session / WebSocket Harness"]
    B --> D["Notebook Downloader"]
    B --> E["Dependency Scanner (%run / notebook.run)"]

    E --> F["Migrate Dependencies First"]
    F --> G["Task Notebook Migration"]

    G --> H["Cell Analyzer"]
    H --> I["Cell-by-Cell Loop"]

    I --> J["Deterministic Rewrites"]
    I --> K["Claude Opus Migration Agent"]
    K --> L["Agent Tools (14)"]

    L --> M["search_catalog / describe_table / list_schemas_and_tables"]
    L --> N["explore_path / suggest_oci_path"]
    L --> O["run_on_cluster"]
    L --> P["read_notebook_source / summarize_notebook / inspect_package_source"]
    L --> Q["submit_code / make_note"]
    L --> R["get_cell_history / get_history_entry / fixup_cell"]

    I --> S["Execute Cell on AIDP"]
    S --> T["4-way Verify (status + stdout + Spark logs + Opus eval)"]
    T --> U{"Pass?"}

    U -->|Yes| V["Save Migrated Cell"]
    U -->|No| W["Claude Fix Agent (up to 10 attempts)"]
    W --> L
    W --> S

    V --> X["Optional: Acceptance Contract"]
    X --> Y{"Drained?"}
    Y -->|Yes / no contract| Z["RESULT: PASS"]
    Y -->|No| AA["RESULT: ACCEPTANCE_CONTRACT_VIOLATED"]

    Z --> AB["Final Notebook + JOB_REPORT"]
    AA --> AB
    AB --> AC["Upload Artifacts"]
```

The agent does work at the migration, verification, fix, and (optionally) acceptance
steps; the surrounding Python code handles ordering, downloading, execution harnessing,
write safety, retries, and uploads.

## System Architecture

```mermaid
flowchart LR
    User["User / CLI"]

    subgraph Inputs["Inputs"]
        DBXJob["Databricks job id"]
        DBXCatalog["Databricks UC catalog"]
        AIDPNotebooks["AIDP workspace notebooks"]
        ManifestJson["Job manifest JSON<br/>(+ optional acceptance_contract)"]
        BucketMap["S3 -> OCI bucket mapping"]
    end

    subgraph Exporter["Optional exporter: dbx_export/"]
        ExportMain["__main__.py"]
        ExportCore["dbx_client / dependency_resolver<br/>sanitizer / validator"]
        ConvertCore["cluster_converter / job_converter / report"]
    end

    subgraph CatalogToolkit["Catalog migration: scripts/"]
        ExtractCatalog["extract_catalog_databricks.py<br/>(UC REST API enumerator)"]
        Rewriter["catalog_ddl_rewriter.py<br/>(18 pure-function DDL rules)"]
        MigrateCatalog["migrate_catalog.py<br/>(batched DDL replay)"]
    end

    subgraph ManifestBuild["Manifest builders: scripts/"]
        BuildDag["build_dag.py"]
        BuildWorkflow["build_dag_from_workflow.py"]
    end

    subgraph MigrationRuntime["Migration runtime: scripts/job_migrate.py"]
        Orchestrator["Job/layer/task orchestrator"]
        DependencyPass["Dependency-first migration"]
        NotebookLoop["Notebook + cell loop"]
        Safety["Write redirects / throttle handling /<br/>upload fallback / migration_registry.json"]
        AcceptanceHook["Optional acceptance_contract hook"]
    end

    subgraph AgentLayer["Agent layer: scripts/agent_migrate.py"]
        MigrateAgent["Migrate cell"]
        VerifyAgent["Verify output (4-way)"]
        FixAgent["Fix failed cell (10 attempts)"]
        RecoveryAgent["Data recovery"]
        Compaction["context_compactor.py"]
        History["Cell history + fixup_cell"]
    end

    subgraph ToolLayer["Agent tools (14)"]
        CatalogTools["search_catalog<br/>describe_table<br/>list_schemas_and_tables"]
        PathTools["explore_path<br/>suggest_oci_path"]
        ClusterTool["run_on_cluster"]
        NotebookTools["read_notebook_source<br/>summarize_notebook<br/>inspect_package_source"]
        HistoryTools["get_cell_history<br/>get_history_entry<br/>fixup_cell"]
        EmitTools["submit_code<br/>make_note"]
    end

    subgraph ClusterHarness["AIDP execution harness"]
        ClusterSession["cluster_session.py<br/>(singleton + StatelessPool)"]
        AidpExecutor["aidp_executor.py<br/>(WebSocket + signer)"]
        Compat["aidp_compat<br/>(dbutils/widgets/fs/path shims)"]
    end

    subgraph AcceptanceLayer["Acceptance contract layer"]
        Contract["acceptance_contract.py<br/>(pure module +<br/>consecutive-zero-window)"]
        Schema["schemas/acceptance_contract.schema.json"]
    end

    subgraph External["External systems"]
        Databricks["Databricks REST APIs<br/>(notebook + UC + jobs)"]
        AIDPWorkspace["AIDP workspace + workflow APIs"]
        AIDPCluster["AIDP Spark cluster"]
        ObjectStorage["OCI Object Storage fallback"]
        Claude["Claude Opus 4.7 API"]
    end

    User --> DBXJob
    User --> DBXCatalog
    User --> AIDPNotebooks
    User --> ManifestJson
    User --> BucketMap

    DBXJob --> ExportMain
    ExportMain --> ExportCore --> ConvertCore
    ExportCore --> Databricks
    ConvertCore --> AIDPWorkspace

    DBXCatalog --> ExtractCatalog
    ExtractCatalog --> Databricks
    ExtractCatalog --> Rewriter
    Rewriter --> MigrateCatalog
    BucketMap --> Rewriter
    MigrateCatalog --> AIDPCluster

    AIDPNotebooks --> BuildDag
    AIDPNotebooks --> BuildWorkflow
    BuildDag --> ManifestJson
    BuildWorkflow --> ManifestJson

    ManifestJson --> Orchestrator
    BucketMap --> Orchestrator
    Orchestrator --> DependencyPass --> NotebookLoop
    NotebookLoop --> Safety
    NotebookLoop --> AcceptanceHook

    AcceptanceHook --> Contract
    Schema -.validates.-> ManifestJson

    NotebookLoop --> MigrateAgent
    NotebookLoop --> VerifyAgent
    NotebookLoop --> FixAgent
    NotebookLoop --> RecoveryAgent
    MigrateAgent --> Claude
    VerifyAgent --> Claude
    FixAgent --> Claude
    RecoveryAgent --> Claude
    Claude --> ToolLayer
    ToolLayer --> ClusterSession
    AgentLayer --> Compaction
    AgentLayer --> History

    NotebookLoop --> ClusterSession
    ClusterSession --> AidpExecutor --> AIDPCluster
    Compat --> AIDPCluster
    NotebookLoop --> Compat
    Contract -. probe SQL .-> ClusterSession

    Safety --> AIDPWorkspace
    Safety --> ObjectStorage
```

The exporter is mostly deterministic Python: discover, copy, validate, and create AIDP
workflow objects. The catalog toolkit is also deterministic (pure-function rewriter +
REST + batched DDL replay). The migration runtime is the agentic part: deterministic
rewrites, live cluster execution, Claude tool use, retries, history, and report
generation.

## Catalog Migration Sequence

```mermaid
sequenceDiagram
    autonumber
    participant U as User / CLI
    participant EX as extract_catalog_databricks.py
    participant DBX as Databricks UC REST
    participant Pack as catalog_pack.json
    participant MIG as migrate_catalog.py
    participant RW as catalog_ddl_rewriter.py (pure)
    participant AIDP as AIDP Cluster (WebSocket)
    participant Manifest as catalog_manifest.json

    U->>EX: --host --token --catalogs --schemas-only --out
    EX->>DBX: GET /api/2.1/unity-catalog/catalogs
    EX->>DBX: GET .../schemas?catalog_name=...
    EX->>DBX: GET .../tables?catalog_name=...&schema_name=... (paginated)
    Note over EX,DBX: List response already includes<br/>columns + properties for most tables
    EX->>DBX: GET .../tables/{full_name}?include_delta_metadata=true (fallback only when columns empty)
    EX->>Pack: write tables + schemas + volumes + errors

    U->>MIG: --pack --aidp-cluster --aidp-lake --catalog-map --out-manifest
    MIG->>RW: for each table: rewrite_table_ddl(...)
    Note over RW: 18 rules: 3-part->2-part name, s3:// -> oci://,<br/>USING DELTA -> USING parquet,<br/>delta.* catch-all scrub, MV/streaming -> UnsupportedDDL
    RW-->>MIG: aidp_full_name + create_table_sql + applied_rules

    MIG->>AIDP: open AIDPSession (signed WebSocket)
    MIG->>AIDP: batch 1 - all CREATE SCHEMA in ONE WS message
    Note over MIG,AIDP: AIDP-specific: per-statement WS DDL is<br/>silently discarded on session close.<br/>Must batch into a single WS message.
    MIG->>AIDP: batch 2..N - chunks of CREATE TABLE statements (size 25)
    AIDP-->>MIG: per-statement OK / ERR JSON

    MIG->>Manifest: write catalog_manifest.json<br/>{table_map, schema_map, applied_rules, skipped, errors}
    MIG-->>U: COMPLETE: N schemas, N tables OK, N skipped, N failed
```

## Notebook Migration Runtime Sequence

```mermaid
sequenceDiagram
    autonumber
    participant U as User / CLI
    participant JM as job_migrate.py
    participant CS as cluster_session.py
    participant AIDP as AIDP Cluster
    participant CTX as context_tools / cell_analyzer
    participant AM as agent_migrate.py
    participant CL as Claude Opus 4.7
    participant TOOLS as Agent Tools (14)
    participant AC as acceptance_contract.py
    participant OUT as AIDP Workspace / Reports

    U->>JM: Run migration with manifest, jobs, cluster, output base
    JM->>JM: Load manifest, bucket mapping, selected jobs
    JM->>JM: Read migration_registry.json (skip already-migrated)
    JM->>CS: Connect or switch to required AIDP cluster
    CS->>AIDP: Open signed WebSocket kernel session
    JM->>AIDP: Bootstrap aidp_compat, output dirs, oidlUtils bridge

    loop Each job in manifest
        JM->>JM: Set migrated base, clear write redirect state, clear history

        loop Each DAG layer / task
            JM->>JM: Check dependencies, skip migrated tasks, merge params
            JM->>AIDP: Download task notebook
            JM->>JM: Scan %run and notebook.run dependencies

            loop Each dependency notebook
                JM->>JM: ensure_migrated dependency first
                JM->>AIDP: Download dependency notebook
                JM->>CTX: Analyze dependency cells
                JM->>AM: Migrate dependency code-only or inline when executed
                AM->>CL: Ask for migration when deterministic rewrites are insufficient
                CL->>TOOLS: Optional path/catalog/cluster inspection
                TOOLS->>AIDP: Execute probes or inspect catalog/path
                TOOLS-->>CL: Tool result
                CL-->>AM: submit_code
                JM->>OUT: Upload migrated dependency notebook
            end

            JM->>AIDP: Download task notebook
            JM->>CTX: Load catalog, bucket mapping, notebook context
            CTX-->>JM: Cell plans and risk/action summaries
            JM->>AIDP: Inject task parameters and runtime bootstrap

            loop Each cell
                JM->>JM: Skip markdown/raw/empty, preserve Slack/notification cells
                JM->>JM: Apply deterministic rewrites and path fixes

                alt Cell still has Databricks-specific markers
                    JM->>AM: call_opus_with_tools(CELL_MIGRATE_PROMPT)
                    AM->>CL: Send cell + context + dep paths + last-100 history
                    CL->>TOOLS: Optional search_catalog / explore_path / run_on_cluster / fixup_cell
                    TOOLS->>AIDP: Run probes in live cluster
                    TOOLS-->>CL: Compact tool result (via context_compactor)
                    CL-->>AM: submit_code migrated cell
                    AM-->>JM: Migrated code
                else No markers remain
                    JM->>JM: Try as-is candidate
                end

                JM->>JM: Apply execution-only write redirects
                JM->>AIDP: Execute cell in shared kernel
                AIDP-->>JM: Outputs, errors, status

                JM->>JM: Verify status, stdout error patterns, Spark logs

                opt Non-trivial output
                    JM->>AM: call_opus_with_tools(verification prompt with original Databricks output)
                    AM->>CL: Ask whether output is acceptable
                    CL->>TOOLS: Optional validation probes
                    TOOLS->>AIDP: Check tables, paths, or sample execution
                    TOOLS-->>CL: Tool result
                    CL-->>AM: PASS: <reason> | ISSUE: <description> | FIX: <suggestion>
                    AM-->>JM: Verification result
                end

                alt Verification passes
                    JM->>JM: Save clean migrated cell, strip runtime-only blocks
                    JM->>JM: Append entry to _cell_history (job-wide, last 100 fed to Opus)
                else Empty data failure on read-only cell
                    JM->>AM: attempt_data_recovery
                    AM->>CL: Identify table/date variables and recovery plan
                    CL->>TOOLS: Query actual available data
                    TOOLS->>AIDP: Probe table/date values
                    TOOLS-->>CL: Candidate dates
                    CL-->>AM: submit_data_recovery_plan
                    AM-->>JM: Test-only override block
                    JM->>AIDP: Re-execute with override, do not save override
                else Fixable code/runtime failure
                    JM->>AM: call_fix(FIX_PROMPT)
                    AM->>CL: Send failing code, error, history, context
                    CL->>TOOLS: Optional probes, history lookup, fixup_cell (rewind+replay)
                    TOOLS->>AIDP: Run probes or replay cells
                    TOOLS-->>CL: Tool result
                    CL-->>AM: submit_code fixed cell
                    AM-->>JM: Fixed code
                    JM->>AIDP: Retry execution (up to 10 attempts)
                else Unfixable permission/systemic failure
                    JM->>JM: Stop retries, mark failed/partial, continue or halt by circuit breaker
                end
            end

            JM->>JM: Determine overall: PASS / PARTIAL / FAIL / PASS_DATA_SUBSTITUTED / PARTIAL_DATA_UNAVAILABLE

            opt overall == PASS AND task.acceptance_contract present
                JM->>AC: run_contract(pending_count_sql, zero_window, max_attempts)
                loop Up to max_attempts
                    AC->>AIDP: spark.sql(pending_count_sql).collect()
                    AIDP-->>AC: count
                    AC->>AC: count == 0 ? increment streak : reset
                    alt streak >= zero_window
                        AC-->>JM: PASSED (drained in N attempts)
                    else max_attempts exhausted
                        AC-->>JM: VIOLATED with last-5-reading diagnostic
                    end
                end
                opt contract VIOLATED
                    JM->>JM: Demote overall -> ACCEPTANCE_CONTRACT_VIOLATED
                end
            end

            JM->>JM: Build final notebook, strip outputs/fix logs/test-only blocks
            JM->>OUT: Upload final.ipynb, reports, execution log
            OUT-->>JM: Workspace upload result

            alt Workspace upload fails
                JM->>OUT: Upload backup to OCI Object Storage
            end

            JM->>JM: Update migration_registry.json (skip-on-rerun key)
            JM->>OUT: Update job report
        end
    end

    JM->>CS: Close session
    JM-->>U: Print migration summary
```

The critical loop is per-cell: deterministic rewrite, optional Claude migration, live
execution, verification, optional Claude fix, retry. The saved notebook keeps clean
migrated code; execution-only safety rewrites, data recovery overrides, and report /
debug logs are stripped before upload. After all cells pass, an OPTIONAL acceptance
contract gates the final PASS verdict by querying a user-supplied SQL probe with a
consecutive-zero-window convergence rule.

## Agent Tools (14)

| Tool | Purpose |
|---|---|
| `explore_path` | Check if OCI/S3/HDFS path exists, list contents, expand globs |
| `suggest_oci_path` | Look up S3/DBFS → OCI path from bucket mapping CSV |
| `search_catalog` | Search Spark catalog for registered tables |
| `run_on_cluster` | Execute arbitrary PySpark on cluster for debugging/verification |
| `describe_table` | Get schema of a Spark table |
| `list_schemas_and_tables` | Discover what's in the Spark catalog |
| `read_notebook_source` | Read a notebook from AIDP workspace |
| `inspect_package_source` | Get source of installed package functions |
| `summarize_notebook` | Fast Sonnet summary of a notebook's purpose |
| `submit_code` | **Required** — Opus MUST return code via this tool, never as text |
| `make_note` | Record migration concern (≤500 chars) in fix log + cell history |
| `get_cell_history` | Scan job-wide execution history (summaries, status, output preview) |
| `get_history_entry` | Get full code + output for a specific history entry |
| `fixup_cell` | Rewind to a history index, replay cells through execute+verify+fix loop |

## Resumability: `migration_registry.json`

`scripts/job_migrate.py` writes a cluster-side `migration_registry.json` keyed by
(job_name, task_key, notebook_path). On restart the orchestrator checks this registry
and skips tasks already marked complete. Pass `--skip-migrated` to enable. Combined
with the executable migrator being driven from a job-slice CSV, this lets very large
corpora (e.g., 463 Navi notebooks across 4 workers) be re-run incrementally without
duplicating work.

## Optional Acceptance Contract (per notebook)

Adds a single extra step AFTER existing 4-way verification, ONLY when the manifest
entry declares one. Pattern adapted from
`codex-plugin-oci-aidp-migration-workbench/aidp-batch-stream-acceptance`.

```yaml
# In manifest, per task (or per job)
acceptance_contract:
  pending_count_sql: |
    SELECT COUNT(*) FROM crl.file_state
    WHERE state IN ('PENDING_SILVER', 'PROCESSING')
  zero_window: 2          # require N consecutive zero readings
  sleep_between_s: 30     # seconds between probes
  max_attempts: 10        # give up after N tries
```

| Outcome | Meaning |
|---|---|
| **PASS** (no contract) | All cells passed 4-way verify. Existing behavior unchanged. |
| **PASS** (contract converged) | All cells passed AND `pending_count` reached 0 for `zero_window` consecutive readings. |
| **ACCEPTANCE_CONTRACT_VIOLATED** | All cells passed BUT `pending_count` never reached zero before `max_attempts`. RESULT log includes diagnostic (`stable` / `decreasing` / `oscillating`) + last-5 readings. |

Absent contract = no-op (back-compat for the 463-notebook Navi corpus).

## AIDP-Specific Findings Encoded in Code

Discovered during the Navi migration + Cerner catalog testing; documented in the
relevant source files.

| Gotcha | Where | Encoded fix |
|---|---|---|
| **Batch-DDL persistence:** per-statement WS DDL is silently discarded on session close | `scripts/migrate_catalog.py` | Batch all DDL into ONE WebSocket execution context (chunked at 25 statements) |
| **CREATE SCHEMA + COMMENT colon parsing:** silently fails to persist when COMMENT contains ISO-timestamp colons | `scripts/catalog_ddl_rewriter.py:schema_create_sql()` | Omit COMMENT clause on CREATE SCHEMA |
| **Delta-runtime properties on non-Delta target:** `delta.columnMapping.mode='name'` corrupts column resolution | `scripts/catalog_ddl_rewriter.DROPPED_PROP_PREFIXES` | Catch-all `delta.` prefix scrub |
| **Partition order:** `partition_index` ≠ column position order on disk | `scripts/catalog_ddl_rewriter.rewrite_table_ddl()` | Sort partition cols by `partition_index` before emitting `PARTITIONED BY` |
| **f-string backslash inside `{}`** is a SyntaxError on Py 3.10/3.11 (PEP 701) | `scripts/catalog_ddl_rewriter.py` | Hoist `',\n'` to local variable |
| **`/tmp` Spark r/w gaps** on AIDP cluster | Navi 14-patch playbook | Code rewrites in cell migration |
| **`.display()` not supported** | Navi 14-patch playbook | Monkey-patch to `.show()` |
| **Empty DataFrame schema fallbacks** | Navi 14-patch playbook | Schema inference rewrites |
| **AIDP_SESSION token expires hourly** | `scripts/aidp_executor.py` | Use `AIDP_API` long-lived profile for unattended runs |

## Common Failure Areas

- **Context pressure**: large notebooks, long Spark output, and many tool calls can
  overflow prompts. `context_compactor.py` truncates tool results and compacts message
  history.
- **Permissions**: IAM, bucket policy, LakeSharing, and workspace write failures usually
  cannot be fixed by code migration.
- **Harness instability**: WebSocket drops, paused clusters, dead kernels, and long
  no-output cells require reconnects and bootstrap replay. `cluster_session.py` runs
  a recycle task every 5 min and pings every 30s.
- **Data gaps**: missing tables, empty schemas, or unavailable date partitions can make
  correct code impossible to validate. `attempt_data_recovery` is the escape hatch.
- **Dependency paths**: `%run` paths can be relative, renamed, missing suffixes, or
  outside the root. The manifest and backfill pass reduce but do not eliminate this risk.
- **Agent overreach**: prompts and deterministic guards prevent common bad rewrites, but
  final notebooks still need review.
- **Cross-cloud catalog migration**: when DBX runs on AWS/Azure and AIDP runs on OCI,
  AIDP cannot read the source bucket directly. The catalog toolkit migrates METADATA
  only — separate data movement (OCI BCP or equivalent) is required.

## File Map (current)

| Path | Role |
|---|---|
| `scripts/job_migrate.py` | Main orchestrator: DAG ordering, dep migration, cell loop, write safety, acceptance hook |
| `scripts/agent_migrate.py` | Opus API wrapper: 14 tools, cell history, prompts (CELL_MIGRATE, FIX, eval) |
| `scripts/aidp_executor.py` | WebSocket execution: `AIDPSession.execute()`, signing, reconnect |
| `scripts/cluster_session.py` | `ClusterSession` singleton + `StatelessPool`: asyncio.Lock, recycle loop |
| `scripts/context_tools.py` | Bucket mapping (S3→OCI), `explore_oci_path`, `search_catalog`, Spark log fetch |
| `scripts/context_compactor.py` | Tool-output dehydration + message-history compaction |
| `scripts/cell_analyzer.py` | Pre-migration cell-by-cell analysis (produces `cell_plan` dicts) |
| `scripts/check_data_availability.py` | Verify data paths/tables before migration |
| `scripts/build_dag.py` | Build execution DAG manifest from `%run` dependencies |
| `scripts/build_dag_from_workflow.py` | Build DAG manifest from Databricks workflow definitions |
| `scripts/migrate_validate.py` | Standalone notebook validator with `compare_outputs()` baseline |
| **`scripts/extract_catalog_databricks.py`** | **PR #18:** REST-API catalog enumerator (no warehouse needed) |
| **`scripts/migrate_catalog.py`** | **PR #18:** Batched-DDL catalog replayer |
| **`scripts/catalog_ddl_rewriter.py`** | **PR #18:** Pure-function DDL transformer (18 rules) |
| **`scripts/acceptance_contract.py`** | **PR #19:** Optional batch/streaming acceptance gate |
| `aidp_compat/` | Drop-in `dbutils` replacement (fs/secrets/widgets/notebook/display/sql) |
| `dbx_export/` | Exporter: Databricks jobs/clusters/workflows → AIDP workflow objects |
| `schemas/acceptance_contract.schema.json` | **PR #19:** JSON Schema for the acceptance contract YAML |
| `tests/test_rewriter_synthetic.py` | **PR #18:** 11 unit tests (8 base + 3 regression) |
| `tests/test_acceptance_contract.py` | **PR #19:** 21 unit tests |
| `tests/fixtures/catalog/` | **PR #18:** 12 real UC + 6 synthetic edge-case fixtures |
| `tests/test_migration_registry.py` | Resumability tests |
| `tests/test_websocket_resilience.py` | WS reconnect / dead-kernel handling tests |
| `reports/s3_to_oci_bucket_mapping.csv` | 470 S3→OCI bucket/namespace mappings |

## What's *not* in this repo

- **Data movement** for migrated tables — use OCI BCP or equivalent. The catalog
  toolkit migrates METADATA only.
- **UC Volumes migration** — REST API access to volumes is read-only in current scope
- **UC ACL replay** — UC privilege model doesn't map 1:1 to AIDP IAM
- **Materialized views / streaming tables** — flagged as `R16_MV_UNSUPPORTED` /
  `R17_STREAMING_UNSUPPORTED` in the rewriter; no AIDP equivalent
- **Post-deploy operations** (governance, lineage, ops recovery) — owned by AIDP DevOps tooling, not this repo
- **Multi-source intake** (SQL files, doc-only requirements) — would require a separate
  source-evidence normalizer; deferred until a customer driver exists
