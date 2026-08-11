"""Regression coverage for datetime imports and customer-defined names."""

import os
import sys


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm


def test_notebook_date_variable_is_not_shadowed_by_implicit_import():
    source = "curr_timestamp = date - timedelta(days=1)\n"
    symbol_scope = {"defined": {"date"}}

    result = jm._add_missing_imports(source, symbol_scope)

    assert "from datetime import date" not in result
    assert "from datetime import timedelta" in result
    assert result.endswith(source)


def test_same_cell_date_variable_is_not_shadowed_by_implicit_import():
    source = "date = datetime.now()\ncurr_timestamp = date - timedelta(days=1)\n"

    result = jm._add_missing_imports(source)

    assert "from datetime import date" not in result
    assert "from datetime import timedelta" in result


def test_unbound_date_still_gets_implicit_import():
    source = "run_date = date(2026, 8, 7)\n"

    result = jm._add_missing_imports(source, {"defined": set()})

    assert "from datetime import date" in result


def test_import_bound_name_parser_follows_python_semantics():
    assert jm._python_import_bound_names("import pandas as pd") == {"pd"}
    assert jm._python_import_bound_names("import package.module") == {"package"}
    assert jm._python_import_bound_names("from datetime import date") == {"date"}
