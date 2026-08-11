#!/usr/bin/env python3
"""Create and verify the migration write-redirect schema on an AIDP cluster."""

from __future__ import annotations

import argparse
import asyncio
import sys

from aidp_executor import AIDPSession, format_outputs
import cluster_lifecycle


SCHEMA = "oracle_ai_automation_overwrite"


async def provision(args: argparse.Namespace) -> None:
    cluster_lifecycle.AIDP_BASE = args.aidp_base.rstrip("/")
    cluster_lifecycle.DATALAKE_OCID = args.lake
    cluster_lifecycle.WORKSPACE_ID = args.workspace
    cluster_lifecycle.OCI_PROFILE = args.profile
    await cluster_lifecycle.ensure_cluster_running(args.cluster)

    session = AIDPSession(
        lake_ocid=args.lake,
        workspace_id=args.workspace,
        cluster_id=args.cluster,
        oci_profile=args.profile,
        session_name="provision_migration_redirect_schema",
    )
    await session.connect()
    try:
        code = f'''
schema = "{SCHEMA}"
qualified_schema = "default." + schema

# AIDP environments differ on whether catalog-qualified CREATE SCHEMA is
# accepted, so try the same qualified/plain variants used by job_migrate.py.
created_via = None
create_errors = []
for label, statement in (
    ("qualified", "CREATE SCHEMA IF NOT EXISTS `default`.`" + schema + "`"),
    ("plain", "CREATE SCHEMA IF NOT EXISTS `" + schema + "`"),
):
    try:
        spark.sql(statement)
        if spark.catalog.databaseExists(schema):
            created_via = label
            break
    except Exception as exc:
        create_errors.append(label + ": " + str(exc))

exists = spark.catalog.databaseExists(schema)
print("REDIRECT_SCHEMA_EXISTS=" + str(exists))
print("REDIRECT_SCHEMA_CREATED_VIA=" + str(created_via))
if create_errors:
    print("REDIRECT_SCHEMA_CREATE_ERRORS=" + " | ".join(create_errors))
if not exists:
    raise RuntimeError("redirect schema is not visible after CREATE SCHEMA attempts")

# Verify effective CREATE/READ/DROP permission rather than trusting DDL status.
probe = qualified_schema + ".__bsrisk_permission_probe"
spark.range(1).write.mode("overwrite").saveAsTable(probe)
rows = spark.table(probe).count()
spark.sql(
    "DROP TABLE IF EXISTS `default`.`" + schema + "`.`__bsrisk_permission_probe`"
)
print("REDIRECT_SCHEMA_WRITE_PROBE_ROWS=" + str(rows))
print("REDIRECT_SCHEMA_READY=" + str(rows == 1))
'''
        result = await session.execute(code, timeout=180)
        output = format_outputs(result.get("outputs", [])) or ""
        print(output)
        if result.get("status") != "ok" or "REDIRECT_SCHEMA_READY=True" not in output:
            raise RuntimeError(
                "Redirect schema provisioning or permission verification failed"
            )
    finally:
        await session.close()


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--lake", required=True)
    parser.add_argument("--workspace", required=True)
    parser.add_argument("--cluster", required=True)
    parser.add_argument(
        "--aidp-base",
        default="https://aidp.ap-mumbai-1.oci.oraclecloud.com/20240831",
    )
    parser.add_argument("--profile", default="DEFAULT")
    args = parser.parse_args()
    try:
        asyncio.run(provision(args))
    except Exception as exc:
        print(f"PROVISION_FAILED={type(exc).__name__}: {exc}", file=sys.stderr)
        raise


if __name__ == "__main__":
    main()
