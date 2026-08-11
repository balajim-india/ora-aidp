"""Regression tests for migration-time data-unavailability classification."""

from __future__ import annotations

import os
import sys

import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))


@pytest.fixture(scope="module")
def jm():
    import job_migrate

    return job_migrate


@pytest.mark.parametrize(
    "output",
    [
        "SparkFileNotFoundException: No file found at path /table/part.parquet",
        "SparkFileNotFoundError: backing parquet file was deleted",
        "pandas.errors.EmptyDataError: No columns to parse from file",
    ],
)
def test_known_data_availability_exceptions_are_not_code_failures(jm, output):
    assert jm._is_empty_data_failure(output, "display(df)")


def test_evaluator_machine_verdict_is_data_unavailable(jm):
    issue = (
        "DATA_UNAVAILABLE_AT_MIGRATION: source logic is unchanged but its "
        "date filter has no matching AIDP rows"
    )
    assert jm._is_empty_data_failure("(0, 0, 0)", "lens", issue)


def test_generic_issue_does_not_become_data_unavailable(jm):
    assert not jm._is_empty_data_failure(
        "NameError: name 'model' is not defined",
        "model.predict(df)",
        "ISSUE: missing import or parameter",
    )


@pytest.mark.parametrize(
    "note",
    [
        "DATA_UNAVAILABLE_AT_MIGRATION: no matching date partitions",
        "DATA_UNAVAIL cascade: upstream filtered frame has zero rows",
        "TABLE_BLOCKED: schema.table is unavailable",
        "PATH_NOT_FOUND: requested partition was not migrated",
    ],
)
def test_explicit_data_notes_are_recognized(jm, note):
    assert jm._notes_indicate_data_unavailable([note])


@pytest.mark.parametrize(
    "note",
    [
        "Missing import: add datetime",
        "NameError caused by missing parameter",
        "The code does not exist in this module",
    ],
)
def test_generic_missing_language_is_not_treated_as_missing_data(jm, note):
    assert not jm._notes_indicate_data_unavailable([note])


def test_prompts_define_the_machine_readable_data_verdict(jm):
    assert "DATA_UNAVAILABLE_AT_MIGRATION:" in jm.CELL_MIGRATE_PROMPT


def test_migration_time_empty_guard_is_rejected(jm):
    baseline = "result = calculate_psi(live_data)"
    candidate = (
        "if live_data is None or live_data.empty:  # empty-data guard at migration time\n"
        "    print('Skipping: no live-flow data')\n"
        "else:\n"
        "    result = calculate_psi(live_data)"
    )
    assert jm._introduces_migration_time_data_guard(baseline, candidate)


def test_existing_customer_empty_guard_is_not_rejected(jm):
    baseline = "if live_data.empty:\n    return {}"
    candidate = "if live_data.empty:\n    return {}\nprint('done')"
    assert not jm._introduces_migration_time_data_guard(baseline, candidate)
