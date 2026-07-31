"""Tests for the pandas-pin pre-flight in scripts/cluster_lifecycle.py.

The AIDP stock cluster image ships pandas 3.0.x; on that version pandas backs
string columns with ArrowStringArray and read_csv/.apply die with a cryptic
`TypeError: Cannot interpret 'dtype('O')'`. default_requirements.txt pins
pandas==2.2.3, but that install can silently not take (observed 2026-07-31 on
a cluster that came up on 3.0.5 despite the pin). `_pandas_pin_violation`
detects the unsupported version so the migration can flag it up front.

Extracted via AST so importing doesn't pull cluster_lifecycle's heavy oci /
requests top-level imports (same pattern as tests/test_dbfs_path_translation.py).

Run: python -m pytest tests/test_verify_pandas_pin.py -v
"""
from __future__ import annotations

import ast
import pathlib
import unittest

REPO = pathlib.Path(__file__).resolve().parent.parent
SRC = REPO / "scripts" / "cluster_lifecycle.py"


def _load_pin_helper():
    """Return _pandas_pin_violation + _PANDAS_MAX_MAJOR_EXCLUSIVE without importing
    the whole module (which needs oci/requests)."""
    tree = ast.parse(SRC.read_text())
    ns: dict = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
            getattr(t, "id", "") == "_PANDAS_MAX_MAJOR_EXCLUSIVE" for t in node.targets
        ):
            exec(compile(ast.Module([node], []), str(SRC), "exec"), ns)
        if isinstance(node, ast.FunctionDef) and node.name == "_pandas_pin_violation":
            exec(compile(ast.Module([node], []), str(SRC), "exec"), ns)
    return ns["_pandas_pin_violation"]


class TestPandasPinViolation(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fn = staticmethod(_load_pin_helper())

    def test_pinned_version_ok(self):
        self.assertIsNone(self.fn("2.2.3"))

    def test_older_2x_ok(self):
        self.assertIsNone(self.fn("2.0.0"))
        self.assertIsNone(self.fn("1.26.4"))

    def test_3x_flagged(self):
        # The exact stock-image version that broke the LPP migration.
        msg = self.fn("3.0.5")
        self.assertIsNotNone(msg)
        self.assertIn("2.2.3", msg)          # names the pin
        self.assertIn("dtype", msg)          # names the symptom
        self.assertIn("default_requirements.txt", msg)  # names the remediation

    def test_future_4x_flagged(self):
        self.assertIsNotNone(self.fn("4.1.0"))

    def test_unparseable_does_not_block(self):
        for bad in ("", "  ", "unknown", None, "abc.def"):
            self.assertIsNone(self.fn(bad), f"should not block on {bad!r}")


if __name__ == "__main__":
    unittest.main()
