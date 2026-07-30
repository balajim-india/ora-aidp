"""Regression coverage for deterministic bare Spark-function imports."""

import os
import sys


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm


def test_adds_bare_spark_sql_function_imports():
    source = '''def read_paths(paths):
    return (spark.read.parquet(*paths)
        .withColumn("dt", to_date(regexp_extract(input_file_name(), r"dt=(\\d+)", 1)))
    )
'''

    result = jm._add_missing_imports(source)

    assert "from pyspark.sql.functions import to_date" in result
    assert "from pyspark.sql.functions import regexp_extract" in result
    assert "from pyspark.sql.functions import input_file_name" in result


def test_respects_grouped_existing_spark_function_imports():
    source = '''from pyspark.sql.functions import input_file_name, regexp_extract, to_date

def read_paths(paths):
    return to_date(regexp_extract(input_file_name(), r"dt=(\\d+)", 1))
'''

    result = jm._add_missing_imports(source)

    assert result == source


def test_does_not_import_f_qualified_spark_functions():
    source = "result = F.to_date(F.regexp_extract(F.input_file_name(), 'x', 1))\n"

    result = jm._add_missing_imports(source)

    assert result == source
