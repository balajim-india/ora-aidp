#!/usr/bin/env python3
"""Generate Databricks-style notebooks for AIDP migration testing.

The notebooks are deliberately unexecuted: they contain Databricks APIs and
synthetic storage paths that must be converted before running on AIDP.
"""
from __future__ import annotations

from pathlib import Path

import nbformat as nbf


ROOT = Path(__file__).parent / "notebooks"


def code(source: str):
    return nbf.v4.new_code_cell(source)


def markdown(source: str):
    return nbf.v4.new_markdown_cell(source)


def write_notebook(name: str, cells, language: str = "python", **fixture_details) -> None:
    metadata = {
        "kernelspec": {"display_name": language.title(), "language": language, "name": language},
        "language_info": {"name": language, "version": "3.11" if language == "python" else ""},
        "aidp_test_fixture": {
            "purpose": "Databricks-to-AIDP migration regression fixture",
            **fixture_details,
        },
    }
    notebook = nbf.v4.new_notebook(cells=cells, metadata=metadata)
    nbf.write(notebook, ROOT / name)


def python_context_group(group: int, source_path: str, table: str):
    """Five contiguous Python cells that should form one conversion group."""
    label = f"g{group:02d}"
    imports = "from pyspark.sql import functions as F\n" if group == 1 else ""
    return [
        code(f"{imports}{label}_source_path = '{source_path}'\n{label}_target_table = '{table}'\n"),
        code(f"{label}_raw = spark.read.format('delta').load({label}_source_path)\n"),
        code(f"{label}_filtered = {label}_raw.filter(F.col('record_status') == 'active')\n"),
        code(f"{label}_typed = {label}_filtered.withColumn('batch_group', F.lit('{label}'))\n"),
        code(f"{label}_row_estimate = {label}_typed.select('batch_group').limit(1000)\n"),
    ]


def mixed_context_group(group: int):
    """Five Python cells whose temporary view is consumed in a following cell."""
    label = f"batch_{group:02d}"
    imports = "from pyspark.sql import functions as F\n" if group == 1 else ""
    return [
        code(f"{imports}{label}_path = 's3a://raw-zone/events/batch={group:02d}/'\n"),
        code(f"{label}_input = spark.read.json({label}_path)\n"),
        code(f"{label}_valid = {label}_input.filter(F.col('event_id').isNotNull())\n"),
        code(f"{label}_projected = {label}_valid.select('event_id', 'event_type', 'event_ts')\n"),
        code(f"{label}_projected.createOrReplaceTempView('{label}_events')\n"),
    ]


def build() -> None:
    ROOT.mkdir(parents=True, exist_ok=True)

    python_lifecycle_cells = [
        markdown("# Python context grouping and write boundaries\n\n61 cells: ten five-cell Python groups separated by writes, SQL, Scala, magics, and notebook calls."),
    ]
    for group in range(1, 11):
        python_lifecycle_cells.extend(python_context_group(
            group, f"s3a://raw-zone/orders/group={group:02d}/", f"sales.catalog.group_{group:02d}"))
        if group == 10:
            continue
        boundary = group % 5
        if boundary == 1:
            python_lifecycle_cells.append(code(f"g{group:02d}_row_estimate.write.mode('append').saveAsTable('sales.catalog.group_{group:02d}_audit')\n"))
        elif boundary == 2:
            python_lifecycle_cells.append(code(f"%sql\nSELECT count(*) AS g{group:02d}_rows FROM sales.catalog.group_{group:02d}_audit\n"))
        elif boundary == 3:
            python_lifecycle_cells.append(code(f"%scala\nval g{group:02d}Check = spark.table(\"sales.catalog.group_{group:02d}_audit\").limit(10)\n"))
        elif boundary == 4:
            python_lifecycle_cells.append(code("%sh\necho 'hard boundary for lifecycle grouping fixture'\n"))
        else:
            python_lifecycle_cells.append(code("dbutils.notebook.run('./child_transform', 0, {'process_date': '2026-08-01'})\n"))
    write_notebook("01_python_context_and_write.ipynb", python_lifecycle_cells,
                   minimum_cells=50, expected_python_groups=10)

    mixed_cells = [
        markdown("# Mixed Python, SQL, and Scala\n\n62 cells: ten Python groups, each followed by SQL or Scala. Cell order must never change."),
    ]
    for group in range(1, 11):
        mixed_cells.extend(mixed_context_group(group))
        if group % 2:
            mixed_cells.append(code(f"%sql\nCREATE OR REPLACE TEMP VIEW batch_{group:02d}_summary AS SELECT event_type, count(*) AS event_count FROM batch_{group:02d}_events GROUP BY event_type\n"))
        else:
            mixed_cells.append(code(f"%scala\nimport org.apache.spark.sql.functions._\nval batch{group:02d}Summary = spark.table(\"batch_{group:02d}_events\").groupBy(\"event_type\").count()\n"))
    write_notebook("02_mixed_python_sql_scala.ipynb", mixed_cells,
                   minimum_cells=50, expected_python_groups=10)

    write_notebook("03_widgets_task_values_and_dependencies.ipynb", [
        markdown("# Parameters, task values, and dependency notebook\n\nExpected: widgets/task values and %run dependency resolution are rewritten or preserved correctly."),
        code("%run ./shared_common\n"),
        code("dbutils.widgets.text('process_date', '2026-08-01')\ndbutils.widgets.dropdown('load_mode', 'incremental', ['full', 'incremental'])\nprocess_date = dbutils.widgets.get('process_date')\n"),
        code("upstream_count = dbutils.jobs.taskValues.get(taskKey='extract', key='row_count', default=0)\nprint(f'upstream rows: {upstream_count}')\n"),
        code("child_result = dbutils.notebook.run('./child_transform', 0, {'process_date': process_date, 'load_mode': dbutils.widgets.get('load_mode')})\n"),
        code("dbutils.jobs.taskValues.set(key='transform_status', value=child_result)\ndbutils.notebook.exit(f'completed={child_result}')\n"),
    ])

    storage_cells = [
        markdown("# Storage, managed tables, and streaming\n\n50 cells: eight Python groups with storage reads, writes, streaming checkpoints, and SQL boundaries."),
    ]
    for group in range(1, 9):
        storage_cells.extend(python_context_group(
            group, f"s3a://landing-bucket/orders/partition={group:02d}/", f"bronze.catalog.orders_{group:02d}"))
        if group == 8:
            continue
        if group % 3 == 1:
            storage_cells.append(code(f"g{group:02d}_row_estimate.write.mode('append').option('path', 's3://curated-bucket/orders/{group:02d}/').saveAsTable('silver.catalog.orders_{group:02d}')\n"))
        elif group % 3 == 2:
            storage_cells.append(code(f"%sql\nSELECT count(*) AS row_count FROM silver.catalog.orders_{group - 1:02d}\n"))
        else:
            storage_cells.append(code(f"stream_{group:02d} = (spark.readStream.format('cloudFiles').option('cloudFiles.format', 'json').load('s3a://landing-bucket/stream/{group:02d}/').writeStream.option('checkpointLocation', 's3://analytics-checkpoints/orders/{group:02d}/').toTable('bronze.catalog.stream_{group:02d}'))\n"))
    storage_cells.append(code("%sql\nSELECT count(*) AS row_count FROM bronze.catalog.orders_08\n"))
    storage_cells.append(code("display(spark.sql('SELECT count(*) AS row_count FROM bronze.catalog.orders_08'))\n"))
    write_notebook("04_storage_tables_streaming.ipynb", storage_cells,
                   minimum_cells=50, expected_python_groups=9)

    write_notebook("05_magic_and_side_effect_boundaries.ipynb", [
        markdown("# Hard magics and side effects\n\nExpected: package, shell, filesystem, and notebook execution cells are never grouped with Python context cells."),
        code("%pip install great-expectations==0.18.12\n"),
        code("import json\nfrom datetime import datetime\n"),
        code("configuration = {'env': 'test', 'run_id': datetime.utcnow().isoformat()}\n"),
        code("%sh\necho \"migration fixture shell boundary\"\n"),
        code("%fs ls s3a://landing-bucket/\n"),
        code("import requests\nrequests.post('https://example.invalid/audit', json=configuration, timeout=2)\n"),
        code("dbutils.notebook.run('./child_transform', 0, {'environment': 'test'})\n"),
    ])

    write_notebook("06_native_scala_etl.ipynb", [
        markdown("# Native Scala ETL\n\nExpected: bare Scala cells become explicit `%scala` cells and remain in original cell order."),
        code("// Databricks notebook source\nimport org.apache.spark.sql.functions._\nimport org.apache.spark.sql.expressions.Window\n"),
        code("val source = spark.read.parquet(\"s3a://raw-zone/customer/\")\nval deduplicated = source.withColumn(\"rn\", row_number.over(Window.partitionBy(\"customer_id\").orderBy(desc(\"updated_at\")))).filter(col(\"rn\") === 1)\n"),
        code("deduplicated.write.format(\"delta\").mode(\"overwrite\").saveAsTable(\"gold.catalog.customer\")\n"),
    ], language="scala")

    write_notebook("07_native_sql_ddl_dml.ipynb", [
        markdown("# Native SQL DDL and DML\n\nExpected: SQL remains SQL, including DDL, external location, merge, and validation query."),
        code("-- Databricks notebook source\nCREATE TABLE IF NOT EXISTS reporting.catalog.daily_kpis (metric_name STRING, metric_value BIGINT)\nUSING DELTA\nLOCATION 's3://reporting-bucket/daily_kpis/'\n"),
        code("MERGE INTO reporting.catalog.daily_kpis AS target\nUSING (SELECT 'orders' AS metric_name, count(*) AS metric_value FROM silver.catalog.orders) AS source\nON target.metric_name = source.metric_name\nWHEN MATCHED THEN UPDATE SET metric_value = source.metric_value\nWHEN NOT MATCHED THEN INSERT (metric_name, metric_value) VALUES (source.metric_name, source.metric_value)\n"),
        code("SELECT metric_name, metric_value FROM reporting.catalog.daily_kpis ORDER BY metric_name\n"),
    ], language="sql")

    write_notebook("shared_common.ipynb", [
        markdown("# Shared dependency for fixture 03"),
        code("from pyspark.sql import functions as F\nDEFAULT_CATALOG = 'analytics.catalog'\n"),
        code("def standardize_columns(frame):\n    return frame.select([F.col(column).alias(column.lower()) for column in frame.columns])\n"),
    ])

    write_notebook("child_transform.ipynb", [
        markdown("# Child notebook called by fixture 03 and 05"),
        code("dbutils.widgets.text('process_date', '')\nprocess_date = dbutils.widgets.get('process_date')\n"),
        code("spark.sql(f\"INSERT INTO analytics.catalog.child_audit SELECT '{process_date}', current_timestamp()\")\n"),
        code("dbutils.notebook.exit('child_success')\n"),
    ])


if __name__ == "__main__":
    build()
