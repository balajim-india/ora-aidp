"""
Integration tests for the AIDP migration toolkit.

Covers:
  1. CellContext - context accumulation across cells
  2. _unwrap_aidp_text - AIDP output JSON unwrapping
  3. safe_io - FUSE-safe pickle/CSV round-trips
  4. AIDPSession - session recycling attributes
  5. OCI_PATH_TOOLS - tool list completeness
"""

import json
import os
import pickle
import sys
import tempfile

import pytest

# ---------------------------------------------------------------------------
# Path setup: import from scripts/ and aidp_compat/
# ---------------------------------------------------------------------------
PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_DIR, "scripts"))
sys.path.insert(0, PROJECT_DIR)

from cell_context import CellContext
from context_tools import _unwrap_aidp_text
from aidp_compat.safe_io import safe_pickle_dump, safe_pickle_load, safe_pandas_to_csv


# ===================================================================
# 1. CellContext
# ===================================================================

class TestCellContextAddCell:
    """add_cell stores entries in newest-first order."""

    def test_single_entry(self):
        ctx = CellContext()
        ctx.add_cell(1, 5, "print('hello')")
        assert len(ctx.entries) == 1
        assert "Cell 1/5" in ctx.entries[0]

    def test_newest_first_ordering(self):
        ctx = CellContext()
        ctx.add_cell(1, 3, "first")
        ctx.add_cell(2, 3, "second")
        ctx.add_cell(3, 3, "third")
        # Most recent entry is at index 0
        assert "Cell 3/3" in ctx.entries[0]
        assert "Cell 2/3" in ctx.entries[1]
        assert "Cell 1/3" in ctx.entries[2]

    def test_entry_includes_status(self):
        ctx = CellContext()
        ctx.add_cell(1, 1, "code", status="ERROR")
        assert "ERROR" in ctx.entries[0]

    def test_entry_includes_fixes(self):
        ctx = CellContext()
        ctx.add_cell(1, 1, "code", fixes=["replaced s3 path", "added import"])
        assert "replaced s3 path" in ctx.entries[0]
        assert "added import" in ctx.entries[0]

    def test_entry_includes_child_info(self):
        ctx = CellContext()
        ctx.add_cell(1, 1, "code", child_info="runs Utils/Config.ipynb")
        assert "runs Utils/Config.ipynb" in ctx.entries[0]

    def test_code_preview_truncated_at_80(self):
        ctx = CellContext()
        long_code = "x" * 200
        ctx.add_cell(1, 1, long_code)
        # The code preview portion should be at most 80 chars of the original
        assert long_code[:80] in ctx.entries[0]
        assert long_code[:81] not in ctx.entries[0]

    def test_output_preview_truncated_at_60(self):
        ctx = CellContext()
        long_output = "o" * 200
        ctx.add_cell(1, 1, "code", output_preview=long_output)
        assert long_output[:60] in ctx.entries[0]
        assert long_output[:61] not in ctx.entries[0]


class TestCellContextToolCache:
    """add_tool_result / get_cached: caching and cache miss."""

    def test_cache_hit(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "oci://b@ns/data"}, "EXISTS dir 5 items")
        result = ctx.get_cached("explore_path", {"path": "oci://b@ns/data"})
        assert result == "EXISTS dir 5 items"

    def test_cache_miss_returns_none(self):
        ctx = CellContext()
        result = ctx.get_cached("explore_path", {"path": "oci://unknown"})
        assert result is None

    def test_cache_hit_increments_counter(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "/p"}, "EXISTS")
        assert ctx._cache_hit_count == 0
        ctx.get_cached("explore_path", {"path": "/p"})
        assert ctx._cache_hit_count == 1
        ctx.get_cached("explore_path", {"path": "/p"})
        assert ctx._cache_hit_count == 2

    def test_cache_miss_does_not_increment_counter(self):
        ctx = CellContext()
        ctx.get_cached("no_tool", {"k": "v"})
        assert ctx._cache_hit_count == 0

    def test_tool_call_count(self):
        ctx = CellContext()
        ctx.add_tool_result("a", {}, "r1")
        ctx.add_tool_result("b", {}, "r2")
        assert ctx._tool_call_count == 2

    def test_different_inputs_are_different_keys(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "/a"}, "result_a")
        ctx.add_tool_result("explore_path", {"path": "/b"}, "result_b")
        assert ctx.get_cached("explore_path", {"path": "/a"}) == "result_a"
        assert ctx.get_cached("explore_path", {"path": "/b"}) == "result_b"


class TestCellContextPathExtraction:
    """add_tool_result extracts structured info from explore_path results."""

    def test_explore_path_exists(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "oci://b@ns/data"}, "EXISTS directory")
        assert ctx.paths_checked["oci://b@ns/data"] == "EXISTS"

    def test_explore_path_not_found(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "oci://b@ns/gone"}, "NOT FOUND")
        assert ctx.paths_checked["oci://b@ns/gone"] == "NOT_FOUND"

    def test_explore_path_error(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "oci://bad"}, "Connection refused")
        assert ctx.paths_checked["oci://bad"] == "ERROR"


class TestCellContextTableExtraction:
    """add_tool_result extracts info from search_catalog results."""

    def test_search_catalog_found(self):
        ctx = CellContext()
        ctx.add_tool_result("search_catalog", {"query": "loan_dues"},
                            "Tables matching 'loan_dues': collection.loan_dues_all")
        assert "loan_dues" in ctx.tables_checked
        # Stores first 120 chars of the result
        assert "collection.loan_dues_all" in ctx.tables_checked["loan_dues"]

    def test_search_catalog_missing(self):
        ctx = CellContext()
        ctx.add_tool_result("search_catalog", {"query": "xyz_fake"},
                            "No tables matching 'xyz_fake'")
        assert ctx.tables_checked["xyz_fake"] == "MISSING"

    def test_suggest_oci_path_stores_suggestion(self):
        ctx = CellContext()
        ctx.add_tool_result("suggest_oci_path", {"path": "s3://my-bucket/data"},
                            "Suggested OCI paths:\n  oci://my-bucket@ns/data\n  oci://alt@ns/data")
        assert any("SUGGESTED" in v for v in ctx.paths_checked.values())


class TestCellContextRender:
    """render() output format and max_entries truncation."""

    def test_render_empty_context(self):
        ctx = CellContext()
        rendered = ctx.render()
        assert rendered == ""

    def test_render_includes_prior_cells_header(self):
        ctx = CellContext()
        ctx.add_cell(1, 2, "code1")
        rendered = ctx.render()
        assert "PRIOR CELLS (newest first):" in rendered

    def test_render_includes_verified_paths(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "oci://bucket@ns/x"}, "EXISTS")
        rendered = ctx.render()
        assert "VERIFIED PATHS:" in rendered
        assert "oci://bucket@ns/x" in rendered

    def test_render_includes_verified_tables(self):
        ctx = CellContext()
        ctx.add_tool_result("search_catalog", {"query": "interactions"},
                            "Tables matching 'interactions': logs.interactions")
        rendered = ctx.render()
        assert "VERIFIED TABLES:" in rendered
        assert "interactions" in rendered

    def test_render_includes_notebook_summaries(self):
        ctx = CellContext()
        ctx.add_notebook_summary("/Utils/Config.ipynb", "Defines S3 bucket constants")
        rendered = ctx.render()
        assert "NOTEBOOK SUMMARIES:" in rendered
        assert "Defines S3 bucket constants" in rendered

    def test_render_includes_cache_stats(self):
        ctx = CellContext()
        ctx.add_tool_result("explore_path", {"path": "/p"}, "EXISTS")
        ctx.get_cached("explore_path", {"path": "/p"})
        rendered = ctx.render()
        assert "Tool cache: 1 hits / 1 total calls" in rendered

    def test_render_max_entries_truncation(self):
        ctx = CellContext()
        for i in range(25):
            ctx.add_cell(i + 1, 25, f"cell_{i}")
        rendered = ctx.render(max_entries=10)
        # Should mention omitted cells
        assert "15 older cells omitted" in rendered
        # The 10 newest entries should be present (cells 16..25)
        assert "Cell 25/25" in rendered
        assert "Cell 16/25" in rendered

    def test_render_no_truncation_when_under_limit(self):
        ctx = CellContext()
        for i in range(3):
            ctx.add_cell(i + 1, 3, f"cell_{i}")
        rendered = ctx.render(max_entries=20)
        assert "omitted" not in rendered


# ===================================================================
# 2. _unwrap_aidp_text
# ===================================================================

class TestUnwrapAidpText:
    """_unwrap_aidp_text handles the JSON wrapping AIDP applies to output."""

    def test_simple_text_plain(self):
        raw = '[{"type": "TEXT_PLAIN", "value": "hello\\n"}]'
        assert _unwrap_aidp_text(raw) == "hello\n"

    def test_multiple_values_concatenated(self):
        raw = '[{"type": "TEXT_PLAIN", "value": "line1\\n"}, {"type": "TEXT_PLAIN", "value": "line2\\n"}]'
        assert _unwrap_aidp_text(raw) == "line1\nline2\n"

    def test_literal_newlines_in_json(self):
        """AIDP sometimes embeds raw newline chars in JSON strings.
        json.loads with strict=False handles this."""
        # Build a JSON string with a literal newline inside the value
        raw = '[{"type": "TEXT_PLAIN", "value": "line1\nline2\n"}]'
        result = _unwrap_aidp_text(raw)
        assert "line1" in result
        assert "line2" in result

    def test_double_send_deduplication(self):
        """AIDP sometimes sends the same output twice as concatenated arrays: ]["""
        chunk = '[{"type": "TEXT_PLAIN", "value": "result\\n"}]'
        raw = chunk + chunk  # produces "][" in the middle
        result = _unwrap_aidp_text(raw)
        # Should deduplicate consecutive identical values
        assert result == "result\n"

    def test_double_send_different_values_kept(self):
        """Consecutive arrays with DIFFERENT values should both be kept."""
        raw = '[{"type": "TEXT_PLAIN", "value": "A"}][{"type": "TEXT_PLAIN", "value": "B"}]'
        result = _unwrap_aidp_text(raw)
        assert "A" in result
        assert "B" in result

    def test_plain_text_passthrough(self):
        raw = "just plain text, no JSON"
        assert _unwrap_aidp_text(raw) == raw

    def test_empty_string(self):
        assert _unwrap_aidp_text("") == ""

    def test_none_like_empty(self):
        # None is falsy, function checks `if not raw_text`
        assert _unwrap_aidp_text(None) == ""

    def test_value_field_only(self):
        """Items with just 'value' key (no 'type') should still be extracted."""
        raw = '[{"value": "data"}]'
        assert _unwrap_aidp_text(raw) == "data"


# ===================================================================
# 3. safe_io
# ===================================================================

class TestSafePickleRoundtrip:
    """safe_pickle_dump and safe_pickle_load with delay=0 for speed."""

    def test_dict_roundtrip(self):
        data = {"key": "value", "numbers": [1, 2, 3]}
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.pkl")
            safe_pickle_dump(data, path, delay=0)
            loaded = safe_pickle_load(path, retries=1, delay=0)
            assert loaded == data

    def test_list_roundtrip(self):
        data = [1, "two", 3.0, None, True]
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.pkl")
            safe_pickle_dump(data, path, delay=0)
            loaded = safe_pickle_load(path, retries=1, delay=0)
            assert loaded == data

    def test_nested_structure_roundtrip(self):
        data = {"a": [{"b": (1, 2)}, set([3, 4])]}
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.pkl")
            safe_pickle_dump(data, path, delay=0)
            loaded = safe_pickle_load(path, retries=1, delay=0)
            assert loaded == data

    def test_creates_parent_directories(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "sub", "dir", "test.pkl")
            safe_pickle_dump(42, path, delay=0)
            assert os.path.exists(path)
            assert safe_pickle_load(path, retries=1, delay=0) == 42

    def test_returns_filepath(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.pkl")
            result = safe_pickle_dump("data", path, delay=0)
            assert result == path

    def test_no_tmp_file_left_behind(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.pkl")
            safe_pickle_dump("data", path, delay=0)
            files = os.listdir(tmpdir)
            assert len(files) == 1
            assert files[0] == "test.pkl"


class TestSafePickleLoadRetry:
    """safe_pickle_load retries on missing file."""

    def test_raises_after_retries_on_missing(self):
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "nonexistent.pkl")
            with pytest.raises(FileNotFoundError, match="not found after"):
                safe_pickle_load(path, retries=2, delay=0)

    def test_single_retry_on_missing(self):
        """With retries=1, should fail immediately without re-sleeping."""
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "gone.pkl")
            with pytest.raises(FileNotFoundError):
                safe_pickle_load(path, retries=1, delay=0)


class TestSafePandasToCsv:
    """safe_pandas_to_csv round-trip."""

    def test_csv_roundtrip(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"a": [1, 2, 3], "b": ["x", "y", "z"]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.csv")
            safe_pandas_to_csv(df, path, delay=0, index=False)
            loaded = pd.read_csv(path)
            pd.testing.assert_frame_equal(df, loaded)

    def test_creates_parent_directories(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"col": [1]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "sub", "data.csv")
            safe_pandas_to_csv(df, path, delay=0, index=False)
            assert os.path.exists(path)

    def test_returns_filepath(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"col": [1]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            result = safe_pandas_to_csv(df, path, delay=0, index=False)
            assert result == path

    def test_no_tmp_file_left_behind(self):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame({"col": [1]})
        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "out.csv")
            safe_pandas_to_csv(df, path, delay=0, index=False)
            files = os.listdir(tmpdir)
            assert len(files) == 1
            assert files[0] == "out.csv"


# ===================================================================
# 4. AIDPSession recycling
# ===================================================================

class TestAIDPSessionRecyclingAttributes:
    """Verify AIDPSession has the new session recycling methods/attributes."""

    def _make_session(self):
        """Import AIDPSession without connecting to anything."""
        from aidp_executor import AIDPSession
        return AIDPSession()

    def test_has_recycle_loop(self):
        session = self._make_session()
        assert hasattr(session, "_recycle_loop")
        assert callable(session._recycle_loop)

    def test_has_do_recycle_sync(self):
        session = self._make_session()
        assert hasattr(session, "_do_recycle_sync")
        assert callable(session._do_recycle_sync)

    def test_has_execute_locked(self):
        session = self._make_session()
        assert hasattr(session, "_execute_locked")
        assert callable(session._execute_locked)

    def test_has_exec_lock_attribute(self):
        session = self._make_session()
        # _exec_lock is initialized to None in __init__, gets set as a
        # threading.Lock on connect()
        assert hasattr(session, "_exec_lock")

    def test_has_recycling_flag(self):
        session = self._make_session()
        assert hasattr(session, "_recycling")
        assert session._recycling is False

    def test_has_recycle_thread_attribute(self):
        session = self._make_session()
        assert hasattr(session, "_recycle_thread")

    def test_has_reconnect_count(self):
        session = self._make_session()
        assert hasattr(session, "_reconnect_count")
        assert session._reconnect_count == 0


# ===================================================================
# 5. OCI_PATH_TOOLS
# ===================================================================

class TestOciPathTools:
    """Verify OCI_PATH_TOOLS list is complete."""

    def _get_tools(self):
        from agent_migrate import OCI_PATH_TOOLS
        return OCI_PATH_TOOLS

    def test_tool_count_is_10(self):
        tools = self._get_tools()
        assert len(tools) == 10, (
            f"Expected 10 tools, got {len(tools)}: "
            f"{[t['name'] for t in tools]}"
        )

    def test_submit_code_present(self):
        tools = self._get_tools()
        names = [t["name"] for t in tools]
        assert "submit_code" in names

    def test_inspect_package_source_present(self):
        tools = self._get_tools()
        names = [t["name"] for t in tools]
        assert "inspect_package_source" in names

    def test_summarize_notebook_present(self):
        tools = self._get_tools()
        names = [t["name"] for t in tools]
        assert "summarize_notebook" in names

    def test_core_exploration_tools_present(self):
        tools = self._get_tools()
        names = [t["name"] for t in tools]
        for expected in ["explore_path", "suggest_oci_path", "search_catalog",
                         "run_on_cluster", "describe_table", "list_schemas_and_tables",
                         "read_notebook_source"]:
            assert expected in names, f"Missing tool: {expected}"

    def test_all_tools_have_input_schema(self):
        tools = self._get_tools()
        for tool in tools:
            assert "input_schema" in tool, f"Tool {tool['name']} missing input_schema"
            assert "type" in tool["input_schema"]

    def test_all_tools_have_description(self):
        tools = self._get_tools()
        for tool in tools:
            assert "description" in tool, f"Tool {tool['name']} missing description"
            assert len(tool["description"]) > 10, (
                f"Tool {tool['name']} has suspiciously short description"
            )
