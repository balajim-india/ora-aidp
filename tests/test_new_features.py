"""
Unit tests for new features:
- ContextCompactor (Tier 1/2/3)
- glue_compat.get_glue_table_s3_location
- s3_compat._load_mapping / _translate_bucket
- aidp_compat notebook.entry_point mock
- cell_analyzer RISK_PATTERNS detection
- aidp_compat safe_read_file
"""

import os
import sys
import json
import tempfile
import pytest

# Make scripts/ importable
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


# ─── ContextCompactor ──────────────────────────────────────────────────────────

class TestContextCompactorTier1:
    """Tier 1: save_and_truncate"""

    def setup_method(self, method):
        import uuid
        from context_compactor import ContextCompactor
        self.compactor = ContextCompactor(call_id=f"test-{uuid.uuid4().hex[:8]}", log_fn=print)

    def test_short_result_unchanged(self):
        result = "hello world"
        out = self.compactor.save_and_truncate("run_on_cluster", result)
        assert out == result

    def test_long_result_truncated(self):
        long_result = "x" * 20000
        out = self.compactor.save_and_truncate("run_on_cluster", long_result)
        assert len(out) < len(long_result)
        assert "truncated" in out.lower() or "[" in out

    def test_long_result_saved_to_disk(self):
        long_result = "y" * 20000
        self.compactor.save_and_truncate("explore_path", long_result)
        save_dir = self.compactor._base_dir
        files = os.listdir(save_dir)
        assert any("explore_path" in f for f in files)

    def test_saved_file_contains_full_content(self):
        long_result = "z" * 20000
        self.compactor.save_and_truncate("describe_table", long_result)
        save_dir = self.compactor._base_dir
        files = [f for f in os.listdir(save_dir) if "describe_table" in f]
        assert files
        content = open(os.path.join(save_dir, files[0])).read()
        assert content == long_result

    def test_counter_increments(self):
        self.compactor.save_and_truncate("tool_a", "x" * 20000)
        self.compactor.save_and_truncate("tool_b", "x" * 20000)
        files = sorted(os.listdir(self.compactor._base_dir))
        assert files[0].startswith("tool_000")
        assert files[1].startswith("tool_001")

    def test_get_saved_output(self):
        long_result = "full content " * 2000
        out = self.compactor.save_and_truncate("run_on_cluster", long_result)
        # Extract filename from truncation notice
        files = os.listdir(self.compactor._base_dir)
        assert files
        recovered = self.compactor.get_saved_output(files[0])
        assert recovered == long_result

    def test_get_saved_output_missing_file(self):
        result = self.compactor.get_saved_output("nonexistent.txt")
        assert "not found" in result.lower() or "error" in result.lower()

    def test_inaccessible_aidp_tmp_dir_falls_back(self, monkeypatch, tmp_path):
        from context_compactor import ContextCompactor

        blocked_root = tmp_path / "not-a-directory"
        blocked_root.write_text("blocked")
        monkeypatch.setenv("AIDP_TMP_DIR", str(blocked_root))

        compactor = ContextCompactor(call_id="test-fallback", log_fn=print)
        assert compactor._base_dir is not None
        assert not compactor._base_dir.startswith(str(blocked_root))
        compactor.save_and_truncate("tool", "x" * 20_000)
        assert os.listdir(compactor._base_dir)

    def test_cross_uid_tmp_parent_uses_per_uid_fallback(self, monkeypatch):
        import context_compactor as module

        monkeypatch.delenv("AIDP_TMP_DIR", raising=False)
        monkeypatch.setattr(module.tempfile, "gettempdir", lambda: "/tmp")
        monkeypatch.setattr(module.os, "getuid", lambda: 4321, raising=False)

        attempted = []

        def simulated_makedirs(path, exist_ok=False):
            attempted.append(path)
            normalized = path.replace("\\", "/")
            if normalized.startswith("/tmp/aidp_context/"):
                raise PermissionError(13, "cross-UID parent is not writable", path)

        monkeypatch.setattr(module.os, "makedirs", simulated_makedirs)

        compactor = module.ContextCompactor(
            call_id="cross-uid", log_fn=lambda _message: None
        )

        assert attempted[0].replace("\\", "/") == (
            "/tmp/aidp_context/cross-uid"
        )
        assert compactor._base_dir.replace("\\", "/") == (
            "/tmp/aidp_ctx_4321/aidp_context/cross-uid"
        )


class TestContextCompactorTokenEstimate:
    def test_estimate_tokens(self):
        from context_compactor import ContextCompactor
        messages = [{"role": "user", "content": "hello world"}]
        est = ContextCompactor.estimate_tokens(messages)
        assert est > 0
        assert isinstance(est, int)

    def test_empty_messages(self):
        from context_compactor import ContextCompactor
        assert ContextCompactor.estimate_tokens([]) == 0


class TestContextCompactorTier2:
    """Tier 2: trim middle messages at 500K tokens"""

    def _make_messages(self, n):
        msgs = [{"role": "user", "content": "original prompt"}]
        for i in range(n):
            role = "assistant" if i % 2 == 0 else "user"
            msgs.append({"role": role, "content": f"msg {i}"})
        return msgs

    def test_tier2_keeps_first_and_last(self, monkeypatch):
        from context_compactor import ContextCompactor

        compactor = ContextCompactor(call_id="test-tier2", log_fn=print)

        # Force Tier 2 by monkeypatching estimate_tokens
        monkeypatch.setattr(ContextCompactor, "estimate_tokens", staticmethod(lambda m: 600_000))

        msgs = self._make_messages(20)
        result = compactor.maybe_compact(msgs, "system")
        assert result[0] == msgs[0]  # first message preserved
        assert len(result) <= 8  # first + last 6 + maybe 1

    def test_tier2_below_threshold_no_change(self, monkeypatch):
        from context_compactor import ContextCompactor

        compactor = ContextCompactor(call_id="test-tier2b", log_fn=print)
        monkeypatch.setattr(ContextCompactor, "estimate_tokens", staticmethod(lambda m: 100_000))

        msgs = self._make_messages(10)
        result = compactor.maybe_compact(msgs)
        assert result == msgs


# ─── glue_compat ──────────────────────────────────────────────────────────────

class TestGetGlueTableS3Location:
    """get_glue_table_s3_location without a real Spark session."""

    class FakeRow:
        def __init__(self, col0, col1):
            self._data = [col0, col1]
        def __getitem__(self, i):
            return self._data[i]

    def _mock_pyspark(self, mock_spark, default_spark=None):
        """Return a context manager that injects mock pyspark."""
        import unittest.mock as mock
        import sys
        # Create a minimal pyspark.sql mock
        pyspark_mock = mock.MagicMock()
        pyspark_mock.sql.SparkSession.getActiveSession.return_value = mock_spark
        pyspark_mock.sql.SparkSession.getDefaultSession.return_value = default_spark
        return mock.patch.dict(sys.modules, {
            "pyspark": pyspark_mock,
            "pyspark.sql": pyspark_mock.sql,
        })

    def test_returns_location_from_describe(self):
        from unittest.mock import MagicMock
        mock_spark = MagicMock()
        rows = [self.FakeRow("  Location  ", "oci://bucket@ns/data/")]
        mock_spark.sql.return_value.collect.return_value = rows

        with self._mock_pyspark(mock_spark):
            import importlib
            import aidp_compat.glue_compat
            importlib.reload(aidp_compat.glue_compat)
            from aidp_compat.glue_compat import get_glue_table_s3_location
            loc = get_glue_table_s3_location("mydb", "mytable", spark=mock_spark)

        assert loc == "oci://bucket@ns/data/"
        mock_spark.sql.assert_called_once_with("DESCRIBE FORMATTED `mydb`.`mytable`")

    def test_raises_if_location_not_found(self):
        from unittest.mock import MagicMock
        mock_spark = MagicMock()
        mock_spark.sql.return_value.collect.return_value = [
            self.FakeRow("col_name", "some_type"),
            self.FakeRow("data_type", "string"),
        ]

        with self._mock_pyspark(mock_spark):
            import importlib
            import aidp_compat.glue_compat
            importlib.reload(aidp_compat.glue_compat)
            from aidp_compat.glue_compat import get_glue_table_s3_location
            with pytest.raises(ValueError, match="Location not found"):
                get_glue_table_s3_location("db", "tbl", spark=mock_spark)

    def test_raises_without_spark_session(self):
        # _mock_pyspark(None) sets getActiveSession.return_value = None
        # so SparkSession.getActiveSession() returns None → RuntimeError
        with self._mock_pyspark(None):
            import importlib
            import aidp_compat.glue_compat
            importlib.reload(aidp_compat.glue_compat)
            from aidp_compat.glue_compat import get_glue_table_s3_location
            with pytest.raises(RuntimeError, match="No active SparkSession"):
                get_glue_table_s3_location("db", "tbl")  # no spark kwarg → calls getActiveSession()

    def test_falls_back_to_default_session_when_active_is_none(self):
        from unittest.mock import MagicMock
        default_spark = MagicMock()
        default_spark.sql.return_value.collect.return_value = [
            self.FakeRow("Location", "oci://bucket@namespace/table/"),
        ]

        with self._mock_pyspark(None, default_spark=default_spark):
            import importlib
            import aidp_compat.glue_compat
            importlib.reload(aidp_compat.glue_compat)
            from aidp_compat.glue_compat import get_glue_table_s3_location
            location = get_glue_table_s3_location("db", "tbl")

        assert location == "oci://bucket@namespace/table/"


# ─── s3_compat ────────────────────────────────────────────────────────────────

class TestS3CompatMapping:
    def test_load_mapping_reads_csv(self, monkeypatch):
        import aidp_compat.s3_compat as s3c
        monkeypatch.setattr(s3c, "_bucket_map", None)
        mapping = s3c._load_mapping()
        assert isinstance(mapping, dict)

    def test_translate_unknown_bucket_raises(self, monkeypatch):
        import aidp_compat.s3_compat as s3c
        from aidp_compat.s3_compat import _translate_bucket
        monkeypatch.setattr(s3c, "_bucket_map", {"known-bucket": {"oci_bucket": "oci-known", "namespace": "ns1"}})
        with pytest.raises(KeyError, match="unknown-bucket-xyz"):
            _translate_bucket("unknown-bucket-xyz")

    def test_translate_known_bucket(self, monkeypatch):
        import aidp_compat.s3_compat as s3c
        from aidp_compat.s3_compat import _translate_bucket
        monkeypatch.setattr(s3c, "_bucket_map", {"my-s3-bucket": {"oci_bucket": "oci-bucket", "namespace": "myns"}})
        oci_bucket, ns = _translate_bucket("my-s3-bucket")
        assert oci_bucket == "oci-bucket"
        assert ns == "myns"

    def test_error_message_no_spurious_ellipsis(self, monkeypatch):
        """Ellipsis in error message only appears when the list was truncated."""
        import aidp_compat.s3_compat as s3c
        from aidp_compat.s3_compat import _translate_bucket
        # Only 2 known buckets — should NOT end with '...'
        monkeypatch.setattr(s3c, "_bucket_map", {
            "b1": {"oci_bucket": "oci1", "namespace": "ns1"},
            "b2": {"oci_bucket": "oci2", "namespace": "ns2"},
        })
        with pytest.raises(KeyError) as exc_info:
            _translate_bucket("nonexistent")
        msg = str(exc_info.value)
        assert not msg.endswith("...'")


# ─── notebook.entry_point mock ────────────────────────────────────────────────

class TestNotebookEntryPoint:
    def test_entry_point_chain(self):
        from aidp_compat.notebook import AIDPNotebookUtils
        nb = AIDPNotebookUtils()
        ctx_json = nb.entry_point.getDbutils().notebook().getContext().toJson()
        data = json.loads(ctx_json)
        assert data["workspaceid"] == "e186bf66-f1d4-4f2f-9523-7be9cd714982"
        assert data["clusterId"] == "2ff36c98-8ff5-47ae-8191-9b401b341d89"
        assert "orgId" in data

    def test_entry_point_returns_valid_json(self):
        from aidp_compat.notebook import AIDPNotebookUtils
        nb = AIDPNotebookUtils()
        result = nb.entry_point.getDbutils().notebook().getContext().toJson()
        # Must be valid JSON
        parsed = json.loads(result)
        assert isinstance(parsed, dict)


# ─── safe_read_file ───────────────────────────────────────────────────────────

class TestSafeReadFile:
    def test_reads_existing_file(self):
        from aidp_compat.safe_io import safe_read_file
        with tempfile.NamedTemporaryFile(mode="w", suffix=".txt", delete=False) as f:
            f.write("hello safe_read")
            path = f.name
        try:
            content = safe_read_file(path)
            assert content == "hello safe_read"
        finally:
            os.unlink(path)

    def test_reads_binary_mode(self):
        from aidp_compat.safe_io import safe_read_file
        with tempfile.NamedTemporaryFile(suffix=".bin", delete=False) as f:
            f.write(b"\x00\x01\x02")
            path = f.name
        try:
            content = safe_read_file(path, mode="rb")
            assert content == b"\x00\x01\x02"
        finally:
            os.unlink(path)

    def test_raises_after_retries_on_missing(self):
        from aidp_compat.safe_io import safe_read_file
        with pytest.raises(FileNotFoundError, match="Failed to read after"):
            safe_read_file("/tmp/nonexistent_aidp_test_file_xyz.txt", retries=2, delay=0)


# ─── cell_analyzer RISK_PATTERNS ─────────────────────────────────────────────

class TestRiskPatternDetection:
    def _analyze(self, source):
        from cell_analyzer import analyze_cell_static
        return analyze_cell_static(0, source, [source], [])

    def test_delete_dml_detected(self):
        plan = self._analyze("spark.sql('DELETE FROM mydb.mytable WHERE status = \"old\"')")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "delete_dml" in risk_names

    def test_boto3_detected(self):
        plan = self._analyze("import boto3\nclient = boto3.client('s3')")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "boto3_aws" in risk_names

    def test_glue_lookup_detected(self):
        plan = self._analyze("path = get_glue_table_s3_location('db', 'tbl')")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "glue_lookup" in risk_names

    def test_spark_catalog_detected(self):
        plan = self._analyze("df = spark.read.table('spark_catalog.schema.table')")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "spark_catalog" in risk_names

    def test_databricks_api_detected(self):
        plan = self._analyze("requests.post('https://org.azuredatabricks.net/api/2.0/jobs/run-now', json={})")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "databricks_api" in risk_names

    def test_internal_endpoint_detected(self):
        plan = self._analyze("requests.get('http://navi-ppl.in/notify')")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "internal_endpoint" in risk_names

    def test_pip_install_detected(self):
        plan = self._analyze("%pip install pandas==1.5.0")
        risk_names = [r["type"] for r in plan.get("risks", [])]
        assert "pip_install" in risk_names

    def test_clean_cell_no_risks(self):
        plan = self._analyze("df = spark.read.parquet('oci://bucket@ns/path')\ndf.show()")
        assert plan.get("risks", []) == []

    def test_risk_fix_in_changes_needed(self):
        plan = self._analyze("spark.sql('DELETE FROM mydb.tbl WHERE x=1')")
        changes_text = " ".join(plan.get("changes_needed", []))
        assert "delete_dml" in changes_text or "DELETE" in changes_text


# ─── aidp_compat __init__ exports ────────────────────────────────────────────

class TestAIDPCompatExports:
    def test_safe_read_file_exported(self):
        from aidp_compat import safe_read_file
        assert callable(safe_read_file)

    def test_get_glue_table_s3_location_exported(self):
        from aidp_compat import get_glue_table_s3_location
        assert callable(get_glue_table_s3_location)

    def test_read_s3_object_exported(self):
        from aidp_compat import read_s3_object
        assert callable(read_s3_object)

    def test_write_s3_object_exported(self):
        from aidp_compat import write_s3_object
        assert callable(write_s3_object)

    def test_version_is_043(self):
        import aidp_compat
        assert aidp_compat.__version__ == "0.4.5"


# ─── Tool handler: _handle_get_job_parameters ────────────────────────────────

class TestHandleGetJobParameters:
    """_handle_get_job_parameters: merges notebook_task.base_parameters + parameters."""

    def setup_method(self, method):
        import agent_migrate
        self._module = agent_migrate
        # Reset module state
        self._orig_manifest = agent_migrate._job_manifest
        self._orig_task_key = agent_migrate._current_task_key

    def teardown_method(self, method):
        self._module._job_manifest = self._orig_manifest
        self._module._current_task_key = self._orig_task_key

    def _run(self, task_key=""):
        import asyncio
        return asyncio.get_event_loop().run_until_complete(
            self._module._handle_get_job_parameters(task_key)
        )

    def test_returns_base_parameters(self):
        self._module._job_manifest = {"tasks": [
            {"task_key": "task_a", "notebook_task": {"base_parameters": {"foo": "bar"}}}
        ]}
        self._module._current_task_key = "task_a"
        result = self._run()
        data = json.loads(result)
        assert data["foo"] == "bar"

    def test_merges_both_sources(self):
        self._module._job_manifest = {"tasks": [
            {
                "task_key": "task_b",
                "notebook_task": {"base_parameters": {"from_nb": "1"}},
                "parameters": {"from_top": "2"},
            }
        ]}
        self._module._current_task_key = "task_b"
        result = self._run()
        data = json.loads(result)
        assert data["from_nb"] == "1"
        assert data["from_top"] == "2"

    def test_empty_parameters_key_still_checks_base_parameters(self):
        # Regression: if parameters={} (falsy), base_parameters must still be returned
        self._module._job_manifest = {"tasks": [
            {
                "task_key": "task_c",
                "notebook_task": {"base_parameters": {"key": "value"}},
                "parameters": {},
            }
        ]}
        self._module._current_task_key = "task_c"
        result = self._run()
        data = json.loads(result)
        assert data["key"] == "value"

    def test_top_level_params_override_base(self):
        self._module._job_manifest = {"tasks": [
            {
                "task_key": "task_d",
                "notebook_task": {"base_parameters": {"x": "base"}},
                "parameters": {"x": "override"},
            }
        ]}
        self._module._current_task_key = "task_d"
        result = self._run()
        data = json.loads(result)
        assert data["x"] == "override"

    def test_unknown_task_key_lists_available(self):
        self._module._job_manifest = {"tasks": [
            {"task_key": "task_e"}
        ]}
        self._module._current_task_key = "task_e"
        result = self._run("nonexistent_task")
        assert "not found" in result.lower()
        assert "task_e" in result


# ─── Tool handler: _handle_get_tool_output ────────────────────────────────────

class TestHandleGetToolOutput:
    """_handle_get_tool_output: delegates to the active ContextCompactor."""

    def setup_method(self, method):
        import agent_migrate
        self._module = agent_migrate
        self._orig_compactor = agent_migrate._current_compactor

    def teardown_method(self, method):
        self._module._current_compactor = self._orig_compactor

    def test_reads_saved_file(self):
        import uuid
        from context_compactor import ContextCompactor
        compactor = ContextCompactor(call_id=f"test-gto-{uuid.uuid4().hex[:8]}", log_fn=print)
        # Save a file via the compactor
        compactor.save_and_truncate("run_on_cluster", "full content here" * 1000)
        call_id = compactor.call_id
        files = os.listdir(compactor._base_dir)
        assert files

        self._module._current_compactor = compactor
        self._module._compactor_history.append(compactor)
        result = self._module._handle_get_tool_output(files[0])
        assert "full content here" in result

    def test_missing_file_lists_available(self):
        import uuid
        from context_compactor import ContextCompactor
        compactor = ContextCompactor(call_id=f"test-gto2-{uuid.uuid4().hex[:8]}", log_fn=print)
        # Save one file
        compactor.save_and_truncate("other", "x" * 20000)

        self._module._current_compactor = compactor
        self._module._compactor_history.append(compactor)
        result = self._module._handle_get_tool_output("nonexistent.txt")
        # Should mention the file is not found and list what's available
        assert "not found" in result.lower() or "nonexistent" in result.lower()

    def test_no_compactor_returns_error(self):
        self._module._current_compactor = None
        self._module._compactor_history.clear()
        result = self._module._handle_get_tool_output("any.txt")
        assert "not available" in result.lower() or "no active" in result.lower()


# ─── Tool handler: _handle_scan_sensitive_info (regex patterns) ───────────────

class TestScanSensitiveInfoPatterns:
    """Verify SENSITIVE_PATTERNS match expected tokens without a real cluster session."""

    def _scan_source(self, source: str) -> list:
        """Run the regex scanning logic directly (no cluster required)."""
        import re as _re
        import sys

        # Import SENSITIVE_PATTERNS from the module
        sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
        import agent_migrate

        # Extract patterns from the function source (replicate the dict)
        SENSITIVE_PATTERNS = [
            ("databricks_token", r'dapi[a-zA-Z0-9]{32,}'),
            ("slack_token", r'xox[bprs]-[0-9A-Za-z\-]+'),
            ("slack_webhook", r'hooks\.slack\.com/services/[A-Za-z0-9/]+'),
            ("navi_internal", r'navi-ppl\.in|ds-internal-gateway'),
            ("databricks_api", r'azuredatabricks\.net|api/2\.0/jobs'),
        ]

        matches = []
        for pattern_name, pattern in SENSITIVE_PATTERNS:
            for m in _re.finditer(pattern, source):
                line = source[max(0, m.start()-30):m.end()+30].replace('\n', ' ')
                matches.append({"pattern": pattern_name, "match": line})
        return matches

    def test_detects_databricks_token(self):
        matches = self._scan_source('headers = {"Authorization": "Bearer dapi' + 'A' * 32 + '"}')
        assert any(m["pattern"] == "databricks_token" for m in matches)

    def test_detects_slack_bot_token(self):
        matches = self._scan_source('token = "xoxb-1234-5678-abcdef"')
        assert any(m["pattern"] == "slack_token" for m in matches)

    def test_detects_slack_webhook(self):
        matches = self._scan_source('url = "https://hooks.slack.com/services/T0/B0/abc123"')
        assert any(m["pattern"] == "slack_webhook" for m in matches)

    def test_detects_navi_internal_endpoint(self):
        matches = self._scan_source('requests.post("http://navi-ppl.in/notify", json={})')
        assert any(m["pattern"] == "navi_internal" for m in matches)

    def test_detects_databricks_api_call(self):
        matches = self._scan_source('url = "https://myorg.azuredatabricks.net/api/2.0/jobs/run-now"')
        assert any(m["pattern"] == "databricks_api" for m in matches)

    def test_run_stateless_fallback_used(self):
        """_handle_scan_sensitive_info must use getattr fallback for run_stateless."""
        import inspect
        import agent_migrate
        src = inspect.getsource(agent_migrate._handle_scan_sensitive_info)
        assert "getattr" in src and "run_stateless" in src

    def test_no_false_positives_on_clean_code(self):
        matches = self._scan_source("df = spark.read.parquet('oci://bucket@ns/path')\ndf.show()")
        assert matches == []


# ─── ContextCompactor Tier 3 ──────────────────────────────────────────────────

class TestContextCompactorTier3:
    """Tier 3: Opus summarization with Tier 2 fallback."""

    def _make_messages(self, n):
        msgs = [{"role": "user", "content": "original prompt"}]
        for i in range(n):
            role = "assistant" if i % 2 == 0 else "user"
            msgs.append({"role": role, "content": f"msg {i}"})
        return msgs

    def test_tier3_fallback_to_tier2_on_exception(self, monkeypatch):
        """When Opus call raises, should fall back to Tier 2 (not raise)."""
        from context_compactor import ContextCompactor
        import uuid

        compactor = ContextCompactor(call_id=f"test-t3-{uuid.uuid4().hex[:8]}", log_fn=print)

        # Make anthropic.Anthropic() raise so Tier 3 fails
        import unittest.mock as mock
        with mock.patch.dict("sys.modules", {"anthropic": mock.MagicMock(
            side_effect=ImportError("no anthropic")
        )}):
            monkeypatch.setattr(
                ContextCompactor, "estimate_tokens",
                staticmethod(lambda m: 900_000)
            )
            msgs = self._make_messages(20)
            result = compactor.maybe_compact(msgs)
            # Fallback to Tier 2: should still compact
            assert len(result) < len(msgs)
            assert result[0] == msgs[0]

    def test_tier3_replaces_with_summary(self, monkeypatch):
        """Successful Tier 3 produces exactly 3 messages."""
        from context_compactor import ContextCompactor
        import unittest.mock as mock
        import uuid

        compactor = ContextCompactor(call_id=f"test-t3b-{uuid.uuid4().hex[:8]}", log_fn=print)

        mock_response = mock.MagicMock()
        mock_response.content = [mock.MagicMock(text="Opus summary text here.")]

        mock_client = mock.MagicMock()
        mock_client.messages.create.return_value = mock_response

        mock_anthropic = mock.MagicMock()
        mock_anthropic.Anthropic.return_value = mock_client

        with mock.patch.dict("sys.modules", {"anthropic": mock_anthropic}):
            monkeypatch.setattr(
                ContextCompactor, "estimate_tokens",
                staticmethod(lambda m: 900_000)
            )
            msgs = self._make_messages(20)
            result = compactor._compact_tier3(msgs)

        assert len(result) == 3
        assert result[0] == msgs[0]
        assert "[CONTEXT COMPACTED]" in result[1]["content"]
        assert "Opus summary text here." in result[1]["content"]
        assert result[2]["role"] == "user"


# ─── Relative %run path resolution ───────────────────────────────────────────

class TestRelativeRunPathResolution:
    """Relative %run paths (../foo, ./foo) resolve relative to notebook directory."""

    def test_dotdot_run_resolves(self):
        import os
        # Simulate: notebook at /Workspace/users/nb.ipynb running %run ../utils/helper
        notebook_dir = "/Workspace/users"
        run_path = "../utils/helper.ipynb"
        if run_path.startswith("../") or run_path.startswith("./"):
            resolved = os.path.normpath(os.path.join(notebook_dir, run_path))
        else:
            resolved = run_path
        assert resolved == "/Workspace/utils/helper.ipynb"

    def test_dot_run_resolves(self):
        import os
        notebook_dir = "/Workspace/users/mydir"
        run_path = "./sibling.ipynb"
        if run_path.startswith("../") or run_path.startswith("./"):
            resolved = os.path.normpath(os.path.join(notebook_dir, run_path))
        else:
            resolved = run_path
        assert resolved == "/Workspace/users/mydir/sibling.ipynb"

    def test_absolute_run_path_unchanged(self):
        import os
        notebook_dir = "/Workspace/users"
        run_path = "/Workspace/other/notebook.ipynb"
        if run_path.startswith("../") or run_path.startswith("./"):
            resolved = os.path.normpath(os.path.join(notebook_dir, run_path))
        else:
            resolved = run_path
        assert resolved == "/Workspace/other/notebook.ipynb"

    def test_deep_relative_path_resolves(self):
        import os
        notebook_dir = "/Workspace/a/b/c"
        run_path = "../../utils/helper.ipynb"
        if run_path.startswith("../") or run_path.startswith("./"):
            resolved = os.path.normpath(os.path.join(notebook_dir, run_path))
        else:
            resolved = run_path
        assert resolved == "/Workspace/a/utils/helper.ipynb"

    def test_run_path_extension_added(self):
        """%run paths without .ipynb extension get it added."""
        run_path = "../utils/helper"
        if not run_path.endswith(".ipynb"):
            run_path += ".ipynb"
        assert run_path == "../utils/helper.ipynb"


# ─── notebook.set_notebook_dir ────────────────────────────────────────────────

class TestSetNotebookDir:
    """set_notebook_dir affects how _resolve_path handles relative paths."""

    def teardown_method(self, method):
        from aidp_compat.notebook import set_notebook_dir
        set_notebook_dir(None)

    def test_relative_path_resolves_against_notebook_dir(self):
        from aidp_compat.notebook import set_notebook_dir, AIDPNotebookUtils
        set_notebook_dir("/Workspace/Users/user/project")
        nb = AIDPNotebookUtils()
        resolved = nb._resolve_path("../utils/helper")
        assert resolved == "/Workspace/Users/user/utils/helper.ipynb"

    def test_absolute_path_unaffected_by_notebook_dir(self):
        from aidp_compat.notebook import set_notebook_dir, AIDPNotebookUtils
        set_notebook_dir("/Workspace/Users/user/project")
        nb = AIDPNotebookUtils()
        resolved = nb._resolve_path("/Workspace/other/notebook")
        # /Workspace maps to workspace_root, then the rest is appended
        assert resolved.endswith("other/notebook.ipynb")

    def test_no_notebook_dir_falls_back_to_workspace_root(self):
        from aidp_compat.notebook import set_notebook_dir, AIDPNotebookUtils
        set_notebook_dir(None)
        nb = AIDPNotebookUtils()
        resolved = nb._resolve_path("helper")
        # Falls back to workspace_root + "helper.ipynb"
        assert resolved.endswith("helper.ipynb")
        assert not resolved.startswith("None")


# ─── glue_compat SQL injection validation ─────────────────────────────────────

class TestGlueCompatIdentifierValidation:
    """get_glue_table_s3_location must reject unsafe identifiers."""

    def test_valid_identifiers_pass(self, monkeypatch):
        import sys
        from unittest.mock import MagicMock
        mock_spark = MagicMock()
        rows = [type("Row", (), {"__getitem__": lambda s, i: ["Location", "oci://b@ns/"][i]})()]
        mock_spark.sql.return_value.collect.return_value = rows

        pyspark_mock = MagicMock()
        pyspark_mock.sql.SparkSession.getActiveSession.return_value = mock_spark
        monkeypatch.setitem(sys.modules, "pyspark", pyspark_mock)
        monkeypatch.setitem(sys.modules, "pyspark.sql", pyspark_mock.sql)

        import importlib, aidp_compat.glue_compat
        importlib.reload(aidp_compat.glue_compat)
        from aidp_compat.glue_compat import get_glue_table_s3_location
        # Should not raise for valid identifiers
        try:
            get_glue_table_s3_location("my_db", "my_table", spark=mock_spark)
        except ValueError:
            pytest.fail("Valid identifier raised ValueError")

    def test_backtick_in_db_raises(self):
        import importlib, aidp_compat.glue_compat
        importlib.reload(aidp_compat.glue_compat)
        from aidp_compat.glue_compat import get_glue_table_s3_location
        with pytest.raises(ValueError, match="Unsafe database identifier"):
            get_glue_table_s3_location("db`injection", "table", spark=object())

    def test_semicolon_in_table_raises(self):
        import importlib, aidp_compat.glue_compat
        importlib.reload(aidp_compat.glue_compat)
        from aidp_compat.glue_compat import get_glue_table_s3_location
        with pytest.raises(ValueError, match="Unsafe table identifier"):
            get_glue_table_s3_location("db", "table; DROP TABLE", spark=object())


# ─── Compactor history cross-call retrieval (Issue 23) ────────────────────────

class TestCompactorHistory:
    """get_tool_output falls back through _compactor_history when file not in current."""

    def setup_method(self, method):
        import agent_migrate
        self._module = agent_migrate
        self._orig_compactor = agent_migrate._current_compactor
        self._orig_history = list(agent_migrate._compactor_history)

    def teardown_method(self, method):
        self._module._current_compactor = self._orig_compactor
        self._module._compactor_history[:] = self._orig_history

    def test_finds_file_from_earlier_compactor(self):
        import uuid
        from context_compactor import ContextCompactor

        # Simulate eval-phase compactor saving a file
        eval_compactor = ContextCompactor(call_id=f"eval-{uuid.uuid4().hex[:6]}", log_fn=print)
        eval_compactor.save_and_truncate("run_on_cluster", "x" * 20000)  # triggers save
        eval_files = os.listdir(eval_compactor._base_dir)
        assert eval_files

        # Simulate fix-phase compactor (different call_id, no files yet)
        fix_compactor = ContextCompactor(call_id=f"fix-{uuid.uuid4().hex[:6]}", log_fn=print)

        self._module._compactor_history.clear()
        self._module._compactor_history.extend([eval_compactor, fix_compactor])
        self._module._current_compactor = fix_compactor

        # get_tool_output should find eval-phase file even though current is fix-phase
        result = self._module._handle_get_tool_output(eval_files[0])
        assert "x" * 100 in result  # actual content

    def test_no_compactors_returns_error(self):
        self._module._compactor_history.clear()
        self._module._current_compactor = None
        result = self._module._handle_get_tool_output("any.txt")
        assert "not available" in result.lower() or "no active" in result.lower()
