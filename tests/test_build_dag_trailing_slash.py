"""Regression coverage for trailing-slash notebook dependencies."""

import asyncio
import builtins
import json
import os
import sys
import types


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

# build_dag imports the OCI-backed session class at module load time. These
# tests exercise only the generated scanner code, so keep them independent of
# the optional OCI SDK.
if "aidp_executor" not in sys.modules:
    aidp_executor_stub = types.ModuleType("aidp_executor")
    aidp_executor_stub.AIDPSession = object
    sys.modules["aidp_executor"] = aidp_executor_stub
if "context_tools" not in sys.modules:
    context_tools_stub = types.ModuleType("context_tools")
    context_tools_stub._unwrap_aidp_text = lambda value: value
    sys.modules["context_tools"] = context_tools_stub


class _ExecutingSession:
    """Execute the scanner's generated cluster code against a virtual notebook."""

    def __init__(self, notebook_path, notebook):
        self.notebook_path = notebook_path
        self.notebook = notebook

    async def _execute_locked(self, code, timeout=60):
        namespace = {}
        original_exists = os.path.exists
        original_open = open

        def fake_exists(path):
            return path == self.notebook_path or original_exists(path)

        class _NotebookFile:
            def __enter__(inner_self):
                return inner_self

            def __exit__(inner_self, *_args):
                return False

            def read(inner_self):
                return json.dumps(self.notebook)

        def fake_open(path, *args, **kwargs):
            if path == self.notebook_path:
                return _NotebookFile()
            return original_open(path, *args, **kwargs)

        output = []

        def fake_print(value):
            output.append(str(value))

        os.path.exists = fake_exists
        try:
            exec(
                compile(code, "<generated-build-dag-scan>", "exec"),
                {
                    **namespace,
                    "__builtins__": {
                        **vars(builtins),
                        "open": fake_open,
                        "print": fake_print,
                    },
                    "os": os,
                },
            )
        finally:
            os.path.exists = original_exists
        return {"outputs": [{"type": "stream", "text": "\n".join(output)}]}


def test_scan_external_notebook_strips_trailing_slash_before_ipynb():
    from build_dag import scan_external_notebook

    notebook_path = "/Workspace/root.ipynb"
    notebook = {
        "metadata": {"language_info": {"name": "python"}},
        "cells": [
            {
                "cell_type": "code",
                "source": [
                    "%run /Users/koneru.saketh@navi.com/Imports/\n",
                    'dbutils.notebook.run("/Users/example/DbutilsChild/", 60)\n',
                    'oidlUtils.notebook.run("/Users/example/OidlChild/", 60)\n',
                ],
            }
        ],
    }
    session = _ExecutingSession(notebook_path, notebook)

    exists, runs = asyncio.run(scan_external_notebook(session, notebook_path))

    assert exists is True
    assert "/Users/koneru.saketh@navi.com/Imports.ipynb" in runs
    assert "/Users/example/DbutilsChild.ipynb" in runs
    assert "/Users/example/OidlChild.ipynb" in runs
    assert not any("/.ipynb" in path for path in runs)


def test_normalize_ws_path_strips_trailing_slash():
    from build_dag import _normalize_ws_path

    assert (
        _normalize_ws_path("/Users/koneru.saketh@navi.com/Imports/")
        == "/Workspace/Users/koneru.saketh@navi.com/Imports.ipynb"
    )
