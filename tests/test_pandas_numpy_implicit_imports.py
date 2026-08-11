"""Regression tests for aliases used in later notebook cells without imports."""

import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm


def test_pandas_and_numpy_aliases_are_injected_when_unbound():
    source = "pdf = pd.DataFrame(rows)\narr = np.array(values)"
    out = jm._add_missing_imports(source, {"defined": set()})
    assert "import pandas as pd" in out
    assert "import numpy as np" in out


def test_known_notebook_scope_prevents_duplicate_alias_imports():
    source = "pdf = pd.DataFrame(rows)\narr = np.array(values)"
    out = jm._add_missing_imports(source, {"defined": {"pd", "np"}})
    assert out == source


def test_comments_and_strings_do_not_trigger_alias_imports():
    source = '# pd.DataFrame\nmessage = "np.array"'
    assert jm._add_missing_imports(source, {"defined": set()}) == source
