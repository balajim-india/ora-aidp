"""Regression tests for AIDP task-value String coercion.

The native JVM method only exposes setTaskValue(String, String). Passing an
integer through Py4J selects a nonexistent (String, Long) overload.
"""

import os
import sys

import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))


@pytest.fixture(scope="module")
def jm():
    import job_migrate

    return job_migrate


def test_positional_numeric_value_is_stringified(jm):
    source = 'dbutils.jobs.taskValues.set("scoring_timestamp", time.time_ns() // 1000)'
    assert jm._rewrite_dbutils_api_renames(source) == (
        'oidlUtils.parameters.setTaskValue('
        '"scoring_timestamp", str(time.time_ns() // 1000))'
    )


def test_keyword_numeric_value_is_stringified(jm):
    source = 'dbutils.jobs.taskValues.set(key="count", value=row_count)'
    assert jm._rewrite_dbutils_api_renames(source) == (
        'oidlUtils.parameters.setTaskValue("count", str(row_count))'
    )


def test_string_literal_is_explicitly_stringified(jm):
    source = 'dbutils.jobs.taskValues.set(key="state", value="READY")'
    assert jm._rewrite_dbutils_api_renames(source) == (
        'oidlUtils.parameters.setTaskValue("state", str("READY"))'
    )


def test_existing_oidlutils_call_is_hardened(jm):
    source = 'oidlUtils.parameters.setTaskValue("scoring_timestamp", scoring_timestamp)'
    assert jm._rewrite_dbutils_api_renames(source) == (
        'oidlUtils.parameters.setTaskValue("scoring_timestamp", str(scoring_timestamp))'
    )


def test_existing_string_coercion_is_idempotent(jm):
    source = 'oidlUtils.parameters.setTaskValue("scoring_timestamp", str(scoring_timestamp))'
    once = jm._rewrite_dbutils_api_renames(source)
    twice = jm._rewrite_dbutils_api_renames(once)
    assert once == source
    assert twice == source


def test_commented_setter_is_unchanged(jm):
    source = '# dbutils.jobs.taskValues.set("count", 1)'
    assert jm._rewrite_dbutils_api_renames(source) == source


def test_numeric_notebook_exit_is_stringified(jm):
    assert jm._rewrite_dbutils_api_renames("dbutils.notebook.exit(0)") == (
        "oidlUtils.notebook.exit(str(0))"
    )


def test_string_notebook_exit_remains_idempotent(jm):
    source = 'oidlUtils.notebook.exit("done")'
    assert jm._rewrite_dbutils_api_renames(source) == source
    assert jm._rewrite_dbutils_api_renames(source) == source
