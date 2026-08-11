from __future__ import annotations

from dbx_export.__main__ import phase2_upload_files, phase2_upload_notebooks
from dbx_export.dbx_client import DbxClient, DbxConfig
from dbx_export.dependency_resolver import FileNode, Graph, NotebookNode
from dbx_export.report import Report


class _Response:
    status_code = 200
    text = '{"content": ""}'

    @staticmethod
    def json():
        return {"content": ""}


class _UnsupportedResponse:
    status_code = 400
    text = '{"error_code": "INVALID_PARAMETER_VALUE", "message": "unsupported format"}'

    @staticmethod
    def json():
        return {}


def _report() -> Report:
    return Report("run", "908233304254603", "/Workspace/ai_tool_exported", "ai_tool")


def test_empty_init_is_preserved_as_zero_byte_utility(monkeypatch):
    monkeypatch.setattr("dbx_export.dbx_client.requests.get", lambda *a, **k: _Response())
    exported = DbxClient(DbxConfig(host="https://example", token="x")).export_notebook(
        "/Workspace/Users/u/project/__init__.py"
    )
    assert exported.content == b""
    assert exported.is_notebook is False
    assert exported.extension == ".py"


def test_empty_init_is_preserved_after_jupyter_falls_back_to_source(monkeypatch):
    responses = iter((_UnsupportedResponse(), _Response()))
    monkeypatch.setattr(
        "dbx_export.dbx_client.requests.get", lambda *a, **k: next(responses)
    )
    exported = DbxClient(DbxConfig(host="https://example", token="x")).export_notebook(
        "/Workspace/Users/u/project/__init__.py"
    )
    assert exported.content == b""
    assert exported.is_notebook is False


def test_plain_or_binary_py_uses_file_probe_not_notebook_probe():
    class Aidp:
        uploaded = None

        def get_notebook(self, path):
            raise AssertionError("utility must not use notebook JSON endpoint")

        def object_exists(self, path):
            return False

        def upload_file(self, path, content, overwrite=False):
            self.uploaded = content

        def download_file(self, path):
            return self.uploaded

    node = NotebookNode("/Users/u/artifacts.py", "run_dep")
    node.content = b"\xb8\x00binary"
    node.is_notebook = False
    node.final_extension = ".py"
    graph = Graph(notebooks={node.dbx_path: node})
    report = _report()

    _, failed = phase2_upload_notebooks(
        Aidp(), graph, "/Workspace/ai_tool_exported", True,
        "run", "908233304254603", report,
    )

    assert failed == []
    assert report.errors == []
    assert report.notebooks[0].status == "VALIDATED"


def test_unavailable_spade_jar_uses_verified_aidp_fallback():
    class Aidp:
        def download_file(self, path):
            assert path.endswith("spade-assembly-1.6.1-fixed.jar")
            return b"valid-fixed-jar"

    uri = "/Workspace/Users/u/spade-1.6.1-assembly (1).jar"
    node = FileNode(uri, "jar", fetch_error="workspace_files_failed")
    graph = Graph(files={uri: node})
    report = _report()

    mapping, failed = phase2_upload_files(
        Aidp(), graph, "/Workspace/ai_tool_exported", False, report,
    )

    assert failed is False
    assert mapping[uri].endswith("spade-assembly-1.6.1-fixed.jar")
    assert report.files[0].status == "VALIDATED"
    assert "verified AIDP fallback" in report.files[0].failure_reason
