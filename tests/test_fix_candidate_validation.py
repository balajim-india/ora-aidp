"""Regression tests for AI fix-candidate syntax validation."""

from __future__ import annotations

import os
import sys


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))


def test_invalid_python_fix_falls_back_to_original():
    import agent_migrate as am

    original = "values = [1, 2, 3]\nlen(values)"
    candidate = "Still 0. Let me investigate the join more carefully."
    messages = []
    actual = am._validated_fix_or_original(original, candidate, messages.append)
    assert actual == original
    assert any("syntactically invalid" in message for message in messages)


def test_valid_python_fix_is_retained():
    import agent_migrate as am

    original = "value = missing_name"
    candidate = "value = supplied_name"
    assert am._validated_fix_or_original(original, candidate) == candidate


def test_non_python_magic_retains_runtime_validation_path():
    import agent_migrate as am

    original = "%scala\nval count = 1"
    candidate = "%scala\nval count = 2"
    assert am._validated_fix_or_original(original, candidate) == candidate
