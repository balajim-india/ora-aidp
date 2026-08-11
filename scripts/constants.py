"""Central constants for the AIDP Databricks migration toolkit.

SINGLE SOURCE OF TRUTH for shared, immutable constants used by more than one
module. If a literal is needed in more than one place, put it HERE and import it
— do NOT copy the value into individual files. (A past review found the MLflow
URL duplicated 5× across prompt strings; this module exists to stop that
recurring.)

────────────────────────────────────────────────────────────────────────────
CONVENTION FOR DEVELOPERS — read before adding anything here
────────────────────────────────────────────────────────────────────────────
1. Only put TRUE constants here — values that never change at runtime.
   Import them:  `from constants import MLFLOW_TRACKING_URI`
   (`scripts/` is on sys.path for the migration tool; `dbx_export` adds it via a
   small guarded import — see cluster_converter.recommended_env_vars.)

2. Do NOT put RUNTIME CONFIG here. Values like DEFAULT_LAKE_OCID / DATALAKE_OCID /
   WORKSPACE_ID / AIDP_BASE are set at runtime from CLI args and mutated inside
   each tool's main(); they intentionally live in their owning module namespace
   (e.g. aidp_executor.DEFAULT_*) so the "set once in main(), read everywhere"
   override works. Centralising those is a separate, tested refactor — moving
   them here naively would break that override mechanism. When that refactor
   happens it should preserve the runtime-override semantics; until then, leave
   them where they are.

3. Keep this module DEPENDENCY-FREE (stdlib only). dbx_export must not depend on
   the heavy migration runtime (anthropic / oci / websocket), so anything it may
   import from here has to stay import-light.

────────────────────────────────────────────────────────────────────────────
SECURITY / PUBLIC-RELEASE NOTE
────────────────────────────────────────────────────────────────────────────
MLFLOW_TRACKING_URI below embeds a plaintext credential. This is now the SINGLE
place it lives in SOURCE, which makes it the one target for the planned move to a
credential store (OCI Vault / AIDP secrets) — rotate the secret in tandem with
that move. Until then, treat this file as secret-bearing: never surface its
value in logs or reports.

EXPOSURE NOTE (review #49) — be accurate: source-code centralization is status
quo, but injecting this value into every new cluster's `sparkEnvVariables`
(consumer #1 below) is a NEW live-infrastructure exposure: after that, the
credential is readable by anyone with cluster-describe permission and by any
notebook running `env`. This is an ACCEPTED INTERIM state — the plan is to
replace the value with an AIDP-credential / secret reference (not a plaintext
URI). It is NOT persisted to the export report JSON (verified), but it does live
in the live cluster-create payload. Rotate the credential (exposed in git since
#35) as part of the AIDP-credential swap.
"""

# MLflow tracking server for migrated notebooks.
# Consumed in two independent places (belt-and-suspenders so MLflow resolves even
# if a notebook forgets mlflow.set_tracking_uri()):
#   1. Cluster-level env var  — dbx_export/cluster_converter.recommended_env_vars()
#      injects it into every new cluster's sparkEnvVariables.
#   2. Runtime prompt guidance — agent_migrate.FIX_PROMPT and
#      job_migrate.CELL_MIGRATE_PROMPT substitute it for the `<MLFLOW_TRACKING_URI>`
#      placeholder so Opus can add mlflow.set_tracking_uri(...) when needed.
MLFLOW_TRACKING_URI = "https://admin:lyDh%3DBS%5DHkhoGu1%3C@mlflow-oci.prod.navi-sa.in"

# Taurus entity_decrypt / entity_encrypt assumed-role ARN.
# entity_decrypt/entity_encrypt are Navi Taurus JVM UDFs (com.navi.dp / DPUdfRegistrar).
# On Databricks the AWS assumed-role ARN they need was picked up from the EC2 instance
# role via the `TAURUS_ARN` JVM system property. AIDP has no instance role, so the
# property is unset and the UDF fails at execution. The field-validated fix (Navi/Subhadip,
# job Top5_1_30_field) is to set TAURUS_ARN explicitly + wrap the encrypted column in an
# `ensure_arn` Scala UDF that re-sets the property inside every executor JVM before the
# Taurus UDF runs. The migration tool injects that snippet deterministically for %scala
# cells using entity_decrypt/entity_encrypt — see _inject_taurus_arn in job_migrate.py.
# Live-verified 2026-08-07 on clusters 5bbc9848 + 39adf6fa (real pincodes decrypted).
#
# NAVI-SPECIFIC VALUE (like MLFLOW_TRACKING_URI above) — interim. TODO(config): replace
# with a config/env value (e.g. AIDP_TAURUS_ARN) or the AIDP credential feature at
# public-release time; keep this constant as the default fallback.
TAURUS_ARN = "arn:aws:sts::594542361424:assumed-role/databricks-ec2-role/i-0865b4b13a1c49e86"
