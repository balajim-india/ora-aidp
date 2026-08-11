"""Execution-only isolation of explicit CREATE TABLE OCI locations."""

import os
import sys


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

from job_migrate import _apply_write_redirects, clear_write_redirect_map


def setup_function():
    clear_write_redirect_map()


def test_create_table_redirects_name_and_explicit_oci_location():
    source = """
spark.sql(\"\"\"
CREATE TABLE IF NOT EXISTS datascience_feature_backup.loan_offer_o1_v177
USING DELTA
LOCATION 'oci://oci-navi-datascience-feature-bucket@bmhoofc0wv5e/ml_central_tables/datascience_feature_backup/loan_offer_o1_v177/partitioned_data'
\"\"\")
"""

    result = _apply_write_redirects(source)

    assert (
        "default.oracle_ai_automation_overwrite."
        "datascience_feature_backup_loan_offer_o1_v177"
    ) in result
    assert (
        "LOCATION "
        "'oci://oracle_ai_automation@bmhoofc0wv5e/"
        "oci-navi-datascience-feature-bucket/"
        "ml_central_tables/datascience_feature_backup/"
        "loan_offer_o1_v177/partitioned_data'"
    ) in result
    assert "LOCATION 'oci://oci-navi-datascience-feature-bucket@" not in result


def test_retry_with_already_redirected_table_still_redirects_location():
    source = """
spark.sql(\"\"\"
CREATE TABLE default.oracle_ai_automation_overwrite.db_tbl
USING PARQUET
LOCATION "oci://prod-bucket@prodns/data/db_tbl"
\"\"\")
"""

    result = _apply_write_redirects(source)

    assert (
        'LOCATION "oci://oracle_ai_automation@bmhoofc0wv5e/'
        'prod-bucket/data/db_tbl"'
    ) in result


def test_non_create_sql_location_is_not_changed_by_this_fix():
    source = """
spark.sql(\"\"\"
ALTER TABLE customer_db.customer_table
SET LOCATION 'oci://prod-bucket@prodns/data/customer_table'
\"\"\")
"""

    result = _apply_write_redirects(source)

    assert "default.oracle_ai_automation_overwrite.customer_db_customer_table" in result
    assert "LOCATION 'oci://prod-bucket@prodns/data/customer_table'" in result


def test_create_table_with_already_sandboxed_location_is_idempotent():
    source = """
spark.sql(\"\"\"
CREATE TABLE customer_db.customer_table
USING DELTA
LOCATION 'oci://oracle_ai_automation@bmhoofc0wv5e/customer/data'
\"\"\")
"""

    once = _apply_write_redirects(source)
    twice = _apply_write_redirects(once)

    assert once == twice
    assert once.count("oracle_ai_automation@bmhoofc0wv5e") == 1
