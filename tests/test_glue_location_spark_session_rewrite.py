"""Regression coverage for explicit SparkSession wiring to the Glue shim."""

import os
import sys


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm


def test_adds_spark_keyword_to_direct_aidp_shim_calls():
    source = '''from aidp_compat import get_glue_table_s3_location
uw = get_glue_table_s3_location("corp_analytics", "pl_uw_fct_tbl")
bliz = get_glue_table_s3_location("data_model", "batch_table")
'''

    result = jm._rewrite_aidp_glue_location_spark_session(source)

    assert 'get_glue_table_s3_location("corp_analytics", "pl_uw_fct_tbl", spark=spark)' in result
    assert 'get_glue_table_s3_location("data_model", "batch_table", spark=spark)' in result


def test_field_learned_pipeline_rewrites_the_reported_cell_shape():
    source = '''from aidp_compat import get_glue_table_s3_location
uw = get_glue_table_s3_location("corp_analytics", "pl_uw_fct_tbl")
bliz = get_glue_table_s3_location("data_model", "batch_flows_response_data_flattened_v2")
bfrd = get_glue_table_s3_location("credit_underwriting", "bau_flows_response_data")
'''

    result = jm._apply_field_learned_swaps(source)

    assert result.count("spark=spark") == 3
    assert jm._apply_field_learned_swaps(result) == result


def test_rewrite_is_idempotent_and_preserves_existing_session_arguments():
    source = '''from aidp_compat import get_glue_table_s3_location
a = get_glue_table_s3_location("db", "one", spark=spark)
b = get_glue_table_s3_location("db", "two", other_spark)
'''

    once = jm._rewrite_aidp_glue_location_spark_session(source)

    assert once == source
    assert jm._rewrite_aidp_glue_location_spark_session(once) == once


def test_multiline_trailing_comma_call_remains_valid():
    source = '''from aidp_compat import get_glue_table_s3_location
path = get_glue_table_s3_location(
    "db",
    "table",
)
'''

    result = jm._rewrite_aidp_glue_location_spark_session(source)

    compile(result, "<converted-cell>", "exec")
    assert '"table", spark=spark' in result


def test_local_customer_helper_with_same_name_is_untouched():
    source = '''def get_glue_table_s3_location(database, table):
    return f"{database}.{table}"

path = get_glue_table_s3_location("db", "table")
'''

    assert jm._rewrite_aidp_glue_location_spark_session(source) == source


def test_qualified_aidp_compat_call_is_rewritten():
    source = 'path = aidp_compat.get_glue_table_s3_location("db", "table")\n'

    result = jm._rewrite_aidp_glue_location_spark_session(source)

    assert result == (
        'path = aidp_compat.get_glue_table_s3_location'
        '("db", "table", spark=spark)\n'
    )


def test_comments_and_strings_are_untouched():
    source = '''from aidp_compat import get_glue_table_s3_location
# get_glue_table_s3_location("db", "commented")
message = 'get_glue_table_s3_location("db", "string")'
'''

    assert jm._rewrite_aidp_glue_location_spark_session(source) == source
