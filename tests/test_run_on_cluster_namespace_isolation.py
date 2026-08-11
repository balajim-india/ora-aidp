"""Regression tests for run_on_cluster diagnostic namespace isolation."""

from __future__ import annotations

import ast
import pathlib


REPO = pathlib.Path(__file__).resolve().parent.parent
AGENT_MIGRATE = REPO / "scripts" / "agent_migrate.py"


def _extract_isolator():
    source = AGENT_MIGRATE.read_text(encoding="utf-8")
    tree = ast.parse(source)
    function = next(
        node
        for node in tree.body
        if isinstance(node, ast.FunctionDef)
        and node.name == "_isolate_run_on_cluster_code"
    )
    namespace = {}
    exec(
        compile(ast.Module(body=[function], type_ignores=[]), str(AGENT_MIGRATE), "exec"),
        namespace,
    )
    return namespace["_isolate_run_on_cluster_code"]


isolate = _extract_isolator()


def test_diagnostic_can_read_live_dataframe_without_rebinding_it(capsys):
    dataframe = object()
    kernel_namespace = {"base": dataframe}

    exec(
        isolate("print(base is not None)\nbase = '/Volumes/model/path'\nprint(base)"),
        kernel_namespace,
    )

    assert kernel_namespace["base"] is dataframe
    assert capsys.readouterr().out.splitlines() == ["True", "/Volumes/model/path"]


def test_diagnostic_imports_definitions_and_loop_targets_do_not_leak():
    kernel_namespace = {"customer_value": 7}

    exec(
        isolate(
            "import json\n"
            "probe_result = customer_value + 1\n"
            "for probe_index in range(1):\n"
            "    pass\n"
            "def probe_function():\n"
            "    return probe_result\n"
        ),
        kernel_namespace,
    )

    assert kernel_namespace == {"customer_value": 7, "__builtins__": kernel_namespace["__builtins__"]}


def test_globals_inside_diagnostic_is_the_isolated_copy():
    kernel_namespace = {"base": "customer-dataframe"}

    exec(isolate("globals()['base'] = 'diagnostic-path'"), kernel_namespace)

    assert kernel_namespace["base"] == "customer-dataframe"
