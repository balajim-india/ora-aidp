"""Tests for dbx_export/cluster_shape_mapping.py — AIDP OCPU/memory normalization.

The expected values in these tests mirror the LIVE-VERIFIED limits captured on
2026-07-29 from the AIDP create-cluster API's own validation messages
(e.g. "Invalid driverShapeConfig.memoryInGBs. Valid values are: [32, 64, 128]."
for amd.generic at 4 OCPU). Re-derive with scripts/discover_shape_limits.py.
"""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # for dbx_export

from dbx_export.cluster_shape_mapping import (  # noqa: E402
    ShapeCapacityError,
    ShapeMappingError,
    apply_learned_limits,
    load_shape_limits,
    normalize_shape_config,
    parse_limits_from_error,
    update_shape_limits,
)

# The committed, live-verified table (region-keyed store; us-ashburn-1).
VERIFIED_TABLE = (Path(__file__).resolve().parent.parent
                  / "config" / "aidp_shape_limits.us-ashburn-1.json")


@pytest.fixture(autouse=True)
def _limits_test_defaults(monkeypatch):
    """Deterministic limits-store context per test: no active region, no
    path override, no env var, and the region-less default pointed at the
    committed verified table (tests override per-case)."""
    from dbx_export import cluster_shape_mapping as csm
    monkeypatch.setattr(csm, "_ACTIVE_REGION", None)
    monkeypatch.setattr(csm, "_PATH_OVERRIDE", None)
    monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", VERIFIED_TABLE)
    monkeypatch.delenv("AIDP_SHAPE_LIMITS_PATH", raising=False)


# ---------------------------------------------------------------------------
# normalize_shape_config — discrete snap model
# ---------------------------------------------------------------------------

class TestNormalizeShapeConfig:
    def test_reported_failure_case_4_ocpu_16gb_raised_to_32gb(self):
        # The exact field case: 4 OCPU / 16 GB -> API says valid [32, 64, 128].
        result = normalize_shape_config(4, 16)
        assert result.ocpus == 4
        assert result.memory_gb == 32
        assert result.was_adjusted

    def test_valid_combos_unchanged(self):
        # All of these exist as real clusters on the verified instance.
        for oc, mem in [(1, 16), (2, 16), (2, 32), (4, 64), (8, 64), (16, 256)]:
            result = normalize_shape_config(oc, mem)
            assert (result.ocpus, result.memory_gb) == (oc, mem)
            assert not result.was_adjusted

    def test_memory_snaps_up_to_next_discrete_step(self):
        # 4 OCPU / 48 GB is INVALID (not just out of range) -> snap up to 64.
        result = normalize_shape_config(4, 48)
        assert result.memory_gb == 64

    def test_memory_above_max_raises(self):
        # 4 OCPU amd max is 128 GB. Clamping down would silently
        # under-provision (runtime OOM), so above-max must fail loudly.
        with pytest.raises(ShapeCapacityError, match="exceeds the maximum"):
            normalize_shape_config(4, 999)

    def test_1_ocpu_8gb_respects_global_floor(self):
        # API's list for 1 OCPU includes 8, but the >=16 global floor rejects it.
        result = normalize_shape_config(1, 8)
        assert result.memory_gb == 16

    def test_invalid_ocpu_count_snaps_up(self):
        # 3 and 6 are not valid OCPU counts -> snap to 4 and 8.
        assert normalize_shape_config(3, 32).ocpus == 4
        assert normalize_shape_config(6, 64).ocpus == 8

    def test_ocpus_above_shape_max_raises(self):
        with pytest.raises(ShapeCapacityError, match="exceeds the maximum"):
            normalize_shape_config(100, 512)                          # amd max 64
        with pytest.raises(ShapeCapacityError, match="exceeds the maximum"):
            normalize_shape_config(64, 512, shape="intel.generic")    # intel max 32

    def test_capacity_error_is_a_shape_mapping_error(self):
        # Callers that treat ShapeMappingError as "no usable table" must be
        # able to single out capacity errors — but generic handlers still work.
        assert issubclass(ShapeCapacityError, ShapeMappingError)

    def test_arm_has_no_1_ocpu(self):
        result = normalize_shape_config(1, 16, shape="arm.generic")
        assert result.ocpus == 2

    def test_arm_64_ocpu_above_512_memory_raises(self):
        # arm.generic 64 OCPU tops out at 512 GB (no 1024) — fail, not clamp.
        with pytest.raises(ShapeCapacityError, match="exceeds the maximum"):
            normalize_shape_config(64, 1024, shape="arm.generic")

    def test_unknown_shape_raises(self):
        with pytest.raises(ShapeMappingError):
            normalize_shape_config(2, 16, shape="does.not.exist")

    def test_gpu_shape_snaps_to_fixed_bundle(self):
        result = normalize_shape_config(4, 64, shape="nvidia.gpu.generic", gpus=1)
        assert result.gpus == 1
        assert result.ocpus == 15

    def test_describe_mentions_adjustment(self):
        assert "adjusted" in normalize_shape_config(4, 16).describe()
        assert "unchanged" in normalize_shape_config(2, 16).describe()


# ---------------------------------------------------------------------------
# Cluster-level settings
# ---------------------------------------------------------------------------

class TestConverterClusterLevelClamps:
    """Cluster-level bounds are enforced by the PRODUCTION path
    (convert_dbx_cluster's inline clamps), not by a separate helper."""

    @staticmethod
    def _convert(spec):
        from dbx_export.cluster_converter import convert_dbx_cluster
        return convert_dbx_cluster(spec, "t", prefix="ai_tool").aidp_payload

    def test_max_workers_clamped_to_2000(self):
        p = self._convert({"node_type_id": "m5.xlarge",
                           "autoscale": {"min_workers": 2, "max_workers": 99999}})
        assert p["workerConfig"]["maxWorkerCount"] == 2000

    def test_auto_termination_clamped_into_live_window(self):
        p = self._convert({"node_type_id": "m5.xlarge", "num_workers": 1,
                           "autotermination_minutes": 5})
        assert p["autoTerminationMinutes"] == 15
        p = self._convert({"node_type_id": "m5.xlarge", "num_workers": 1,
                           "autotermination_minutes": 100000})
        assert p["autoTerminationMinutes"] == 44640

    def test_dbx_never_terminate_omits_key(self):
        p = self._convert({"node_type_id": "m5.xlarge", "num_workers": 1,
                           "autotermination_minutes": 0})
        assert "autoTerminationMinutes" not in p

    def test_min_workers_above_max_lowered_and_logged(self):
        # Only reachable from a corrupt spec (DBX rejects min > max), but the
        # rewrite must be visible in the mapping log like every other clamp.
        from dbx_export.cluster_converter import convert_dbx_cluster
        conv = convert_dbx_cluster(
            {"node_type_id": "m5.xlarge",
             "autoscale": {"min_workers": 200, "max_workers": 100}},
            "t", prefix="ai_tool")
        assert conv.aidp_payload["workerConfig"]["minWorkerCount"] == 100
        assert conv.aidp_payload["workerConfig"]["maxWorkerCount"] == 100
        assert any("minWorkerCount 200 -> 100" in ln
                   for ln in conv.shape_mapping_log_lines)


# ---------------------------------------------------------------------------
# Databricks node-type conversion — through the REAL exporter path
# (convert_dbx_cluster -> resolve_shape -> _shape_config normalization).
# node_type_catalog.DBX_NODE_CATALOG is the single node-type source of truth.
# ---------------------------------------------------------------------------

def _convert_worker(node_type_id):
    from dbx_export.cluster_converter import convert_dbx_cluster
    conv = convert_dbx_cluster(
        {"node_type_id": node_type_id, "num_workers": 1}, "t", prefix="ai_tool")
    wc = conv.aidp_payload["workerConfig"]
    return wc["workerShape"], wc["workerShapeConfig"]


class TestDatabricksConversion:
    def test_i3_xlarge_maps_to_valid_shape(self):
        # i3.xlarge = Intel 4 vCPU / 30.5 GB -> 2 OCPU, memory snapped to 32.
        shape, cfg = _convert_worker("i3.xlarge")
        assert shape == "intel.generic"
        assert cfg["ocpus"] == 2
        assert cfg["memoryInGBs"] == 32

    def test_c5_2xlarge_previously_fell_to_tiny_fallback(self):
        # The reported divergence case: c5.2xlarge = Intel 8 vCPU / 16 GB.
        # Must resolve via the catalog (4 OCPU) with memory snapped to the
        # 4-OCPU floor (32) — NOT the unknown-type fallback (1 OCPU / 16 GB).
        shape, cfg = _convert_worker("c5.2xlarge")
        assert shape == "intel.generic"
        assert cfg["ocpus"] == 4
        assert cfg["memoryInGBs"] == 32

    def test_m5_xlarge_valid_without_adjustment(self):
        # m5.xlarge = Intel 4 vCPU / 16 GB -> 2 OCPU / 16 GB, already valid.
        shape, cfg = _convert_worker("m5.xlarge")
        assert shape == "intel.generic"
        assert cfg["ocpus"] == 2
        assert cfg["memoryInGBs"] == 16

    def test_arm_type_keeps_vcpu_count(self):
        # ARM (Graviton) vCPUs are physical cores: OCPU = vCPU (1:1).
        shape, cfg = _convert_worker("r6g.xlarge")  # ARM 4 vCPU / 32 GB
        assert shape == "arm.generic"
        assert cfg["ocpus"] == 4
        assert cfg["memoryInGBs"] == 32

    def test_no_second_node_type_catalog_exists(self):
        # Regression guard for the two-catalogs drift bug: the validity
        # module must not grow its own node-type table again.
        from dbx_export import cluster_shape_mapping as csm
        assert not hasattr(csm, "AWS_NODE_TYPES")
        assert not hasattr(csm, "from_databricks_spec")


# ---------------------------------------------------------------------------
# Limits load/save round trip
# ---------------------------------------------------------------------------

class TestLimitsConfig:
    def test_repo_config_is_the_source_of_truth(self):
        # config/aidp_shape_limits.json must exist and carry the verified table.
        limits = load_shape_limits()
        assert limits["amd.generic"]["memory_by_ocpu"]["4"] == [32, 64, 128]

    def test_metadata_keys_filtered_out(self, tmp_path):
        cfg = tmp_path / "limits.json"
        cfg.write_text(json.dumps(
            {"_meta": {"verified": "x"},
             "amd.generic": {"ocpus_valid": [1, 2, 4]}}))
        limits = load_shape_limits(cfg)
        assert "_meta" not in limits
        assert limits["amd.generic"]["ocpus_valid"] == [1, 2, 4]

    def test_missing_file_raises_with_guidance(self, tmp_path):
        with pytest.raises(ShapeMappingError, match="discover_shape_limits"):
            load_shape_limits(tmp_path / "missing.json")

    def test_missing_file_optional_returns_empty(self, tmp_path):
        assert load_shape_limits(tmp_path / "missing.json", required=False) == {}

    def test_corrupt_file_raises(self, tmp_path):
        cfg = tmp_path / "limits.json"
        cfg.write_text("{not json")
        with pytest.raises(ShapeMappingError):
            load_shape_limits(cfg)

    def test_corrupt_file_raises_even_when_not_required(self, tmp_path):
        # A corrupt file must NEVER silently become an empty table — a later
        # save would clobber recoverable data.
        cfg = tmp_path / "limits.json"
        cfg.write_text("{not json")
        with pytest.raises(ShapeMappingError, match="CORRUPT"):
            load_shape_limits(cfg, required=False)

    def test_env_var_overrides_default_path(self, tmp_path, monkeypatch):
        cfg = tmp_path / "region.json"
        cfg.write_text(json.dumps({"amd.generic": {"ocpus_valid": [1]}}))
        monkeypatch.setenv("AIDP_SHAPE_LIMITS_PATH", str(cfg))
        assert load_shape_limits()["amd.generic"]["ocpus_valid"] == [1]

    def test_update_transaction_preserves_concurrent_writes(self, tmp_path):
        from dbx_export.cluster_shape_mapping import update_shape_limits
        cfg = tmp_path / "limits.json"
        # State on disk includes shape C written by "another process" after
        # this process last looked at the file — the transaction re-reads
        # under the lock, so C must survive.
        cfg.write_text(json.dumps({
            "_meta": {"verified": "x"},
            "shapeA.generic": {"ocpus_valid": [1]},
            "shapeC.generic": {"ocpus_valid": [4]},
        }))
        update_shape_limits(
            lambda limits: limits.update(
                {"shapeB.generic": {"ocpus_valid": [2]}}),
            cfg)
        raw = json.loads(cfg.read_text())
        assert set(raw) == {"_meta", "shapeA.generic", "shapeB.generic",
                            "shapeC.generic"}
        assert raw["_meta"]["verified"] == "x"

    def test_update_transaction_refuses_corrupt_file(self, tmp_path):
        from dbx_export.cluster_shape_mapping import update_shape_limits
        cfg = tmp_path / "limits.json"
        cfg.write_text("{not json")
        with pytest.raises(ShapeMappingError, match="CORRUPT"):
            update_shape_limits(lambda limits: None, cfg)
        assert cfg.read_text() == "{not json"  # untouched, not clobbered

    def test_update_preserves_metadata(self, tmp_path):
        cfg = tmp_path / "limits.json"
        cfg.write_text(json.dumps({"_meta": {"verified": "2026-07-29"},
                                   "amd.generic": {"ocpus_valid": [1]}}))
        update_shape_limits(
            lambda limits: limits.update({"amd.generic": {"ocpus_valid": [1, 2]}}),
            cfg)
        raw = json.loads(cfg.read_text())
        assert raw["_meta"]["verified"] == "2026-07-29"
        assert raw["amd.generic"]["ocpus_valid"] == [1, 2]

    def test_update_then_load_round_trip(self, tmp_path):
        cfg = tmp_path / "sub" / "limits.json"
        update_shape_limits(
            lambda limits: limits.update(
                {"amd.generic": {"ocpus_valid": [2], "memory_by_ocpu": {"2": [32]}}}),
            cfg)
        assert load_shape_limits(cfg)["amd.generic"]["ocpus_valid"] == [2]

    def test_normalize_honors_injected_limits(self):
        limits = {"amd.generic": {
            "ocpus_valid": [2], "memory_by_ocpu": {"2": [64]}}}
        result = normalize_shape_config(2, 16, limits=limits)
        assert result.memory_gb == 64

    def test_missing_memory_list_raises(self):
        limits = {"amd.generic": {"ocpus_valid": [2], "memory_by_ocpu": {}}}
        with pytest.raises(ShapeMappingError, match="no memory list"):
            normalize_shape_config(2, 16, limits=limits)


# ---------------------------------------------------------------------------
# 400-message parsing (self-healing) — real captured messages
# ---------------------------------------------------------------------------

class TestParseLimitsFromError:
    def test_real_memory_valid_values_message(self):
        out = parse_limits_from_error(
            '{ "code" : "InvalidParameter", "message" : '
            '"Invalid driverShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128]." }',
            ocpus=4)
        assert out["memory_valid_values"] == [32, 64, 128]

    def test_real_ocpus_valid_values_message(self):
        out = parse_limits_from_error(
            "Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2, 4, 8, 16, 32, 64].")
        assert out["ocpus_valid"] == [1, 2, 4, 8, 16, 32, 64]

    def test_executor_variant_message(self):
        out = parse_limits_from_error(
            "Invalid executorShapeConfig.memoryInGBs.  Valid values are: [16, 32, 64].")
        assert out["memory_valid_values"] == [16, 32, 64]

    def test_global_bounds_messages(self):
        out = parse_limits_from_error(
            "driverConfig.driverShapeConfig.memoryInGBs must be greater than or equal to 16; "
            "workerConfig.workerShapeConfig.memoryInGBs must be less than or equal to 2000")
        assert out["memory_gb_min"] == 16
        assert out["memory_gb_max"] == 2000

    def test_unrelated_error_returns_empty(self):
        assert parse_limits_from_error("NotAuthorizedOrNotFound") == {}

    def test_apply_learned_limits_updates_table(self):
        limits = {"amd.generic": {"ocpus_valid": [1, 2],
                                  "memory_by_ocpu": {"2": [16]}}}
        changed = apply_learned_limits(
            limits, "amd.generic", 2, {"memory_valid_values": [16, 32, 64]})
        assert changed
        assert limits["amd.generic"]["memory_by_ocpu"]["2"] == [16, 32, 64]
        # idempotent second apply
        assert not apply_learned_limits(
            limits, "amd.generic", 2, {"memory_valid_values": [16, 32, 64]})


# ---------------------------------------------------------------------------
# Partial tables (built incrementally by the self-heal path)
# ---------------------------------------------------------------------------

class TestPartialTables:
    def test_memory_only_entry_keeps_requested_ocpus(self):
        # A self-heal 400 teaches one memory list but no OCPU list — the
        # requested OCPU count must be kept and only memory snapped.
        limits = {"gpu.a10": {"memory_by_ocpu": {"8": [64, 128]}}}
        result = normalize_shape_config(8, 100, shape="gpu.a10", limits=limits)
        assert result.ocpus == 8
        assert result.memory_gb == 128

    def test_unlearned_ocpu_count_still_raises(self):
        limits = {"gpu.a10": {"memory_by_ocpu": {"8": [64, 128]}}}
        with pytest.raises(ShapeMappingError, match="no memory list"):
            normalize_shape_config(16, 128, shape="gpu.a10", limits=limits)


# ---------------------------------------------------------------------------
# dbx_export create-payload self-heal
# ---------------------------------------------------------------------------

class TestLearnLimitsAndRenormalize:
    @staticmethod
    def _payload(shape="amd.generic", ocpus=4, mem=16):
        cfg = {"ocpus": ocpus, "gpus": 0, "memoryInGBs": mem}
        return {
            "displayName": "t",
            "driverConfig": {"driverShape": shape, "driverShapeConfig": dict(cfg)},
            "workerConfig": {"workerShape": shape, "workerShapeConfig": dict(cfg)},
        }

    def test_learns_from_400_and_renormalizes_both_roles(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")

        payload = self._payload(ocpus=4, mem=16)
        lines = learn_limits_and_renormalize(
            payload,
            'Invalid executorShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].')
        assert lines  # something was learned
        assert payload["driverConfig"]["driverShapeConfig"]["memoryInGBs"] == 32
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 32
        # and the learned list was persisted for future clusters
        saved = json.loads((tmp_path / "limits.json").read_text())
        assert saved["amd.generic"]["memory_by_ocpu"]["4"] == [32, 64, 128]

    def test_unparseable_error_returns_empty(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        payload = self._payload()
        assert learn_limits_and_renormalize(payload, "NotAuthorizedOrNotFound") == []
        # payload untouched
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 16

    def test_ocpus_only_error_snaps_ocpus_without_memory_table(self, tmp_path, monkeypatch):
        # gpu.a10 has no memory table; AIDP validates OCPUs first, so the 400
        # carries ONLY the valid OCPU list. The heal must still mutate the
        # payload (snap OCPUs) — not signal a retry of an identical body.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        payload = self._payload(shape="gpu.a10", ocpus=4, mem=64)
        err = "Invalid driverShapeConfig.ocpus.  Valid values are: [15, 30]."

        lines = learn_limits_and_renormalize(payload, err)
        assert lines  # retry justified...
        assert payload["driverConfig"]["driverShapeConfig"]["ocpus"] == 15  # ...because it mutated
        assert payload["workerConfig"]["workerShapeConfig"]["ocpus"] == 15
        # OCPU list persisted for future runs
        saved = json.loads((tmp_path / "limits.json").read_text())
        assert saved["gpu.a10"]["ocpus_valid"] == [15, 30]

        # Same error again on the already-snapped payload: nothing new to
        # learn, nothing mutates -> no retry (caller re-raises).
        assert learn_limits_and_renormalize(payload, err) == []
        assert payload["workerConfig"]["workerShapeConfig"]["ocpus"] == 15

    def test_bound_only_error_clamps_memory(self, tmp_path, monkeypatch):
        # ">= 16" style errors carry no list; the parsed bound must still be
        # applied to the payload so the retry is meaningful.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        payload = self._payload(shape="gpu.a10", ocpus=15, mem=1)
        err = ("driverConfig.driverShapeConfig.memoryInGBs must be greater "
               "than or equal to 16")
        lines = learn_limits_and_renormalize(payload, err)
        assert lines
        assert payload["driverConfig"]["driverShapeConfig"]["memoryInGBs"] == 16
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 16

    def test_learning_without_mutation_does_not_retry(self, tmp_path, monkeypatch):
        # A new-to-the-file list whose values the payload already satisfies:
        # persist it, but an identical payload must NOT be retried.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        payload = self._payload(shape="gpu.a10", ocpus=15, mem=64)
        err = "Invalid driverShapeConfig.ocpus.  Valid values are: [15, 30]."
        assert learn_limits_and_renormalize(payload, err) == []
        # ...even though the list WAS persisted for future clusters
        saved = json.loads((tmp_path / "limits.json").read_text())
        assert saved["gpu.a10"]["ocpus_valid"] == [15, 30]

    def test_memory_list_not_applied_to_role_with_different_ocpus(self, tmp_path, monkeypatch):
        # The memory list in a 400 is specific to the OCPU count it was about.
        # A driver with a different OCPU count must not blindly inherit it.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        payload = self._payload(shape="gpu.a10", ocpus=30, mem=48)
        payload["workerConfig"]["workerShapeConfig"] = {
            "ocpus": 15, "gpus": 1, "memoryInGBs": 48}
        err = ("Invalid executorShapeConfig.memoryInGBs.  "
               "Valid values are: [64, 128].")  # learned for the worker's 15 OCPU
        lines = learn_limits_and_renormalize(payload, err)
        assert lines
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 64
        # driver is at 30 OCPU — the 15-OCPU list must not touch it
        assert payload["driverConfig"]["driverShapeConfig"]["memoryInGBs"] == 48


# ---------------------------------------------------------------------------
# Discovery probe cleanup (leaked-cluster protection)
# ---------------------------------------------------------------------------

def _import_with_sdk_stubs(module_name, stubs):
    """Import a module with temporary stubs for heavy SDK imports that the
    logic under test never calls (oci/websocket/requests are only used at
    runtime). Stubs are removed from sys.modules afterwards so other test
    files can still import the real packages where they exist."""
    import importlib
    import types
    stubbed = []
    for mod in stubs:
        if mod not in sys.modules:
            sys.modules[mod] = types.ModuleType(mod)
            stubbed.append(mod)
    try:
        return importlib.import_module(module_name)
    finally:
        for mod in stubbed:
            sys.modules.pop(mod, None)


def _import_discover_module():
    return _import_with_sdk_stubs("discover_shape_limits", ("oci", "websocket"))


class _FakeResponse:
    def __init__(self, status_code, text="", json_body=None, headers=None):
        self.status_code = status_code
        self.text = text
        self._json = json_body if json_body is not None else {}
        self.headers = headers or {}

    def json(self):
        return self._json


class TestCleanupProbeCluster:
    SESSION = {"base": "https://x", "lake": "l", "ws": "w", "signer": None}
    ACCEPTED = '{"key": "abc-123"}'

    def test_retries_through_409s_until_deleted(self, monkeypatch):
        # Live-observed behavior: DELETE 409s while the cluster is CREATING
        # (~6 min), then succeeds. Cleanup must retry, not fire-and-forget.
        dsl = _import_discover_module()
        responses = [_FakeResponse(409), _FakeResponse(409), _FakeResponse(204)]
        calls = []
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: calls.append(url) or responses.pop(0))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl.cleanup_probe_cluster(self.SESSION, self.ACCEPTED) is True
        assert len(calls) == 3

    def test_404_counts_as_already_gone(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(404))
        assert dsl.cleanup_probe_cluster(self.SESSION, self.ACCEPTED) is True

    def test_budget_exhaustion_returns_false(self, monkeypatch):
        # Endless 409s past the budget must report failure so the caller
        # aborts the sweep instead of leaking one cluster per probe.
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl, "DELETE_RETRY_BUDGET_SEC", 0)
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(409, "ongoing operation"))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl.cleanup_probe_cluster(self.SESSION, self.ACCEPTED) is False

    def test_unexpected_error_returns_false(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(500, "boom"))
        assert dsl.cleanup_probe_cluster(self.SESSION, self.ACCEPTED) is False

    def test_missing_key_returns_false(self):
        dsl = _import_discover_module()
        assert dsl.cleanup_probe_cluster(self.SESSION, "not json") is False

    def test_delete_retry_survives_request_exceptions(self, monkeypatch):
        # DELETE is idempotent — a lost response must be retried, not crash.
        import requests as real_requests
        dsl = _import_discover_module()
        state = {"n": 0}
        def flaky_delete(url, **kw):
            state["n"] += 1
            if state["n"] == 1:
                raise real_requests.RequestException("read timeout")
            return _FakeResponse(204)
        monkeypatch.setattr(dsl.requests, "delete", flaky_delete)
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl.cleanup_probe_cluster(self.SESSION, self.ACCEPTED) is True
        assert state["n"] == 2


# ---------------------------------------------------------------------------
# Ambiguous POST failures (non-idempotent create) — reconcile by unique name
# ---------------------------------------------------------------------------

class TestAmbiguousPostReconciliation:
    SESSION = {"base": "https://x", "lake": "l", "ws": "w", "signer": None}

    def test_accepted_but_response_lost_is_reconciled_not_retried(self, monkeypatch):
        # POST accepted server-side, response times out: the probe must find
        # the uniquely-named cluster, delete it, and report "accepted" —
        # WITHOUT sending the create again.
        import requests as real_requests
        dsl = _import_discover_module()
        posts, deletes = [], []
        def timing_out_post(url, **kw):
            posts.append(kw["json"]["displayName"])
            raise real_requests.exceptions.ReadTimeout("read timeout")
        monkeypatch.setattr(dsl.requests, "post", timing_out_post)
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda sa, exact=None, prefix=None: ["k1"])
        monkeypatch.setattr(dsl, "_delete_cluster_with_retry",
                            lambda sa, key: deletes.append(key) or True)
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)

        status, text = dsl.probe(self.SESSION, "amd.generic", 4, 17)
        assert status == dsl.PROBE_ACCEPTED_RECONCILED and text == ""
        assert len(posts) == 1          # never re-sent
        assert deletes == ["k1"]        # cleaned by reconciliation
        assert posts[0].startswith(dsl.PROBE_NAME_PREFIX)

    def test_ambiguous_failure_with_no_cluster_retries_safely(self, monkeypatch):
        import requests as real_requests
        dsl = _import_discover_module()
        state = {"n": 0}
        def flaky_post(url, **kw):
            state["n"] += 1
            if state["n"] == 1:
                raise real_requests.exceptions.ReadTimeout("read timeout")
            return _FakeResponse(400, "Valid values are: [16, 32].")
        monkeypatch.setattr(dsl.requests, "post", flaky_post)
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda sa, exact=None, prefix=None: [])
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        status, text = dsl.probe(self.SESSION, "amd.generic", 4, 17)
        assert status == 400 and state["n"] == 2

    def test_connect_timeout_retries_without_reconciliation(self, monkeypatch):
        # ConnectTimeout = request provably never sent -> plain retry, no listing.
        import requests as real_requests
        dsl = _import_discover_module()
        state = {"n": 0, "listed": False}
        def flaky_post(url, **kw):
            state["n"] += 1
            if state["n"] == 1:
                raise real_requests.exceptions.ConnectTimeout("no route")
            return _FakeResponse(400, "Valid values are: [16, 32].")
        monkeypatch.setattr(dsl.requests, "post", flaky_post)
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda *a, **kw: state.update(listed=True) or [])
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        status, _ = dsl.probe(self.SESSION, "amd.generic", 4, 17)
        assert status == 400
        assert state["listed"] is False

    def test_reconciliation_listing_failure_aborts(self, monkeypatch):
        import requests as real_requests
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "post",
                            lambda url, **kw: (_ for _ in ()).throw(
                                real_requests.exceptions.ReadTimeout("t")))
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda *a, **kw: None)  # listing failed = unknown state
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        with pytest.raises(SystemExit):
            dsl.probe(self.SESSION, "amd.generic", 4, 17)

    def test_find_clusters_by_name_paginates_and_matches(self, monkeypatch):
        dsl = _import_discover_module()
        pages = [
            _FakeResponse(200, json_body={"items": [
                {"displayName": f"{dsl.PROBE_NAME_PREFIX}_aaaa1111", "key": "k1"},
                {"displayName": "customer_cluster", "key": "k2"},
            ]}, headers={"opc-next-page": "p2"}),
            _FakeResponse(200, json_body={"items": [
                {"displayName": f"{dsl.PROBE_NAME_PREFIX}_bbbb2222", "key": "k3"},
            ]}),
        ]
        monkeypatch.setattr(dsl.requests, "get", lambda url, **kw: pages.pop(0))
        keys = dsl._find_clusters_by_name(self.SESSION, prefix=dsl.PROBE_NAME_PREFIX)
        assert keys == ["k1", "k3"]  # both pages scanned, customer cluster untouched

    def test_find_clusters_by_name_listing_error_returns_none(self, monkeypatch):
        import requests as real_requests
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "get",
                            lambda url, **kw: (_ for _ in ()).throw(
                                real_requests.RequestException("boom")))
        assert dsl._find_clusters_by_name(self.SESSION, exact="x") is None

    def test_sweep_deletes_leftovers_from_crashed_runs(self, monkeypatch):
        dsl = _import_discover_module()
        deletes = []
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda sa, exact=None, prefix=None: ["old1", "old2"])
        monkeypatch.setattr(dsl, "_delete_cluster_with_retry",
                            lambda sa, key: deletes.append(key) or True)
        dsl.sweep_leftover_probe_clusters(self.SESSION)
        assert deletes == ["old1", "old2"]

    def test_sweep_aborts_when_leftover_cannot_be_deleted(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda sa, exact=None, prefix=None: ["stuck"])
        monkeypatch.setattr(dsl, "_delete_cluster_with_retry",
                            lambda sa, key: False)
        with pytest.raises(SystemExit):
            dsl.sweep_leftover_probe_clusters(self.SESSION)

    def test_sweep_aborts_when_listing_fails(self, monkeypatch):
        # Unknown state is never safe to probe on top of — same policy as
        # POST reconciliation (was: warn and continue).
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl, "_find_clusters_by_name",
                            lambda sa, exact=None, prefix=None: None)
        with pytest.raises(SystemExit):
            dsl.sweep_leftover_probe_clusters(self.SESSION)


# ---------------------------------------------------------------------------
# Discovery CLI honors AIDP_SHAPE_LIMITS_PATH (per-region stores)
# ---------------------------------------------------------------------------

class TestDiscoveryCliOutputResolution:
    def test_env_var_honored_when_no_output_flag(self, tmp_path, monkeypatch):
        # Operator follows the documented per-region setup: env var set, no
        # --output. The write must land in the regional file (with truthful
        # _meta.region/verified), and the default file must stay untouched.
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()

        default_file = tmp_path / "default.json"
        regional_file = tmp_path / "ap-mumbai-1.json"
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", default_file)
        monkeypatch.setenv("AIDP_SHAPE_LIMITS_PATH", str(regional_file))

        monkeypatch.setattr(dsl, "get_oci_signer", lambda p: ({}, None))
        monkeypatch.setattr(dsl, "get_region_from_ocid", lambda o: "ap-mumbai-1")
        monkeypatch.setattr(dsl, "sweep_leftover_probe_clusters", lambda sa: None)
        monkeypatch.setattr(
            dsl, "discover_shape",
            lambda sa, shape: (
                ({"ocpus_valid": [1], "memory_by_ocpu": {"1": [16]}}, [])
                if shape == "amd.generic" else ({}, [])))
        monkeypatch.setattr(
            "sys.argv",
            ["discover_shape_limits.py", "--lake-ocid", "ocid1.datalake.oc1.bom.x",
             "--workspace-id", "w", "--shapes", "amd.generic"])

        dsl.main()  # exit 0 path returns normally

        assert not default_file.exists()  # default store untouched
        raw = json.loads(regional_file.read_text())
        assert raw["amd.generic"]["memory_by_ocpu"]["1"] == [16]
        assert raw["_meta"]["region"] == "ap-mumbai-1"  # truthful provenance
        assert raw["_meta"]["verified"]  # stamped in the same transaction

    def test_explicit_output_flag_beats_env_var(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        explicit_file = tmp_path / "explicit.json"
        env_file = tmp_path / "env.json"
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "default.json")
        monkeypatch.setenv("AIDP_SHAPE_LIMITS_PATH", str(env_file))

        monkeypatch.setattr(dsl, "get_oci_signer", lambda p: ({}, None))
        monkeypatch.setattr(dsl, "get_region_from_ocid", lambda o: "ap-mumbai-1")
        monkeypatch.setattr(dsl, "sweep_leftover_probe_clusters", lambda sa: None)
        monkeypatch.setattr(
            dsl, "discover_shape",
            lambda sa, shape: ({"ocpus_valid": [1],
                                "memory_by_ocpu": {"1": [16]}}, []))
        monkeypatch.setattr(
            "sys.argv",
            ["discover_shape_limits.py", "--lake-ocid", "ocid1.datalake.oc1.bom.x",
             "--workspace-id", "w", "--shapes", "amd.generic",
             "--output", str(explicit_file)])

        dsl.main()
        assert explicit_file.exists()
        assert not env_file.exists()

    def test_meta_updates_merged_in_transaction(self, tmp_path):
        from dbx_export.cluster_shape_mapping import update_shape_limits
        cfg = tmp_path / "limits.json"
        cfg.write_text(json.dumps({"_meta": {"verified": "old", "method": "m"}}))
        update_shape_limits(
            lambda limits: limits.update({"amd.generic": {"ocpus_valid": [1]}}),
            cfg, meta_updates={"region": "ap-mumbai-1", "verified": "new"})
        raw = json.loads(cfg.read_text())
        assert raw["_meta"] == {"verified": "new", "method": "m",
                                "region": "ap-mumbai-1"}


# ---------------------------------------------------------------------------
# Cross-region protection: never merge into another region's table
# ---------------------------------------------------------------------------

def _run_discovery_main(dsl, monkeypatch, argv_extra=(), failed=()):
    """Drive dsl.main() with all network layers stubbed. discover_shape
    returns one amd entry plus the given failed-probe list."""
    monkeypatch.setattr(dsl, "get_oci_signer", lambda p: ({}, None))
    monkeypatch.setattr(dsl, "get_region_from_ocid", lambda o: "ap-mumbai-1")
    monkeypatch.setattr(dsl, "sweep_leftover_probe_clusters", lambda sa: None)
    monkeypatch.setattr(
        dsl, "discover_shape",
        lambda sa, shape: ({"ocpus_valid": [1, 2],
                            "memory_by_ocpu": {"1": [16]}}, list(failed)))
    monkeypatch.setattr(
        "sys.argv",
        ["discover_shape_limits.py", "--lake-ocid", "ocid1.datalake.oc1.bom.x",
         "--workspace-id", "w", "--shapes", "amd.generic", *argv_extra])
    dsl.main()


class TestCrossRegionProtection:
    ASHBURN_FILE = {
        "_meta": {"region": "us-ashburn-1", "verified": "2026-07-29"},
        "amd.generic": {"ocpus_valid": [1, 2],
                        "memory_by_ocpu": {"1": [16, 32], "2": [16, 32, 64]}},
    }

    @staticmethod
    def _set_store_dir(csm, monkeypatch, tmp_path):
        """Point the region-keyed store at tmp: regional files resolve as
        siblings of this (nonexistent) unscoped default."""
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        return tmp_path / "aidp_shape_limits.ap-mumbai-1.json"

    def test_default_run_targets_regional_file_never_other_regions(
            self, tmp_path, monkeypatch):
        # Region-keyed resolution: a Mumbai run writes its OWN regional file
        # and cannot even see an Ashburn table sitting in the store dir.
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        regional = self._set_store_dir(csm, monkeypatch, tmp_path)
        ashburn = tmp_path / "aidp_shape_limits.us-ashburn-1.json"
        ashburn.write_text(json.dumps(self.ASHBURN_FILE))
        before = ashburn.read_text()
        _run_discovery_main(dsl, monkeypatch)
        assert regional.exists()
        assert json.loads(regional.read_text())["_meta"]["region"] == "ap-mumbai-1"
        assert ashburn.read_text() == before  # other region untouched

    def test_explicit_output_to_mismatched_file_aborts(self, tmp_path, monkeypatch):
        # Pointing --output at a differently-labeled table must ABORT
        # without writing (a mixed-region table must never be produced).
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        self._set_store_dir(csm, monkeypatch, tmp_path)
        cfg = tmp_path / "ashburn.json"
        cfg.write_text(json.dumps(self.ASHBURN_FILE))
        before = cfg.read_text()
        with pytest.raises(SystemExit) as exc:
            _run_discovery_main(dsl, monkeypatch,
                                argv_extra=["--output", str(cfg)], failed=[2])
        assert exc.value.code == 1
        assert cfg.read_text() == before  # byte-identical, nothing merged

    def test_replace_region_starts_fresh(self, tmp_path, monkeypatch):
        # Explicit override on a mismatched explicit file: discard the
        # Ashburn table, start fresh for Mumbai. Partial run -> no
        # 'verified' claim; per-shape verification records the failure.
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        self._set_store_dir(csm, monkeypatch, tmp_path)
        cfg = tmp_path / "ashburn.json"
        cfg.write_text(json.dumps(self.ASHBURN_FILE))
        with pytest.raises(SystemExit) as exc:  # partial run still exits 2
            _run_discovery_main(dsl, monkeypatch,
                                argv_extra=["--output", str(cfg),
                                            "--replace-region"], failed=[2])
        assert exc.value.code == 2
        raw = json.loads(cfg.read_text())
        assert raw["_meta"]["region"] == "ap-mumbai-1"
        assert "verified" not in raw["_meta"]           # partial: no claim
        assert raw["_meta"]["verification"]["amd.generic"] == {
            "status": "partial", "date": raw["_meta"]["verification"]["amd.generic"]["date"],
            "unverified_ocpus": ["2"]}
        # No Ashburn value survived the replace
        assert raw["amd.generic"]["memory_by_ocpu"] == {"1": [16]}

    def test_same_region_partial_keeps_previous_verified(self, tmp_path, monkeypatch):
        # A partial re-run in the SAME region merges per-key but must not
        # re-stamp 'verified' — it marks the shape partial instead.
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        regional = self._set_store_dir(csm, monkeypatch, tmp_path)
        regional.write_text(json.dumps({
            "_meta": {"region": "ap-mumbai-1", "verified": "2026-07-01",
                      "verification": {"amd.generic": {"status": "verified",
                                                       "date": "2026-07-01"}}},
            "amd.generic": {"ocpus_valid": [1, 2],
                            "memory_by_ocpu": {"1": [8], "2": [16, 32]}},
        }))
        with pytest.raises(SystemExit) as exc:
            _run_discovery_main(dsl, monkeypatch, failed=[2])
        assert exc.value.code == 2
        raw = json.loads(regional.read_text())
        assert raw["_meta"]["verified"] == "2026-07-01"  # untouched
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "partial"
        assert raw["_meta"]["verification"]["amd.generic"]["unverified_ocpus"] == ["2"]
        assert raw["amd.generic"]["memory_by_ocpu"]["1"] == [16]      # re-verified
        assert raw["amd.generic"]["memory_by_ocpu"]["2"] == [16, 32]  # kept

    def test_subset_run_does_not_stamp_file_wide_verified(self, tmp_path, monkeypatch):
        # A successful --shapes amd.generic run against a file that ALSO
        # stores arm entries must not relabel the whole file as verified —
        # the retained arm entries were never probed this run.
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        regional = self._set_store_dir(csm, monkeypatch, tmp_path)
        regional.write_text(json.dumps({
            "_meta": {"region": "ap-mumbai-1", "verified": "2026-07-01",
                      "verification": {"arm.generic": {"status": "partial",
                                                       "date": "2026-07-01",
                                                       "unverified_ocpus": ["32"]}}},
            "amd.generic": {"ocpus_valid": [1], "memory_by_ocpu": {"1": [16]}},
            "arm.generic": {"ocpus_valid": [2], "memory_by_ocpu": {"2": [16]}},
        }))
        _run_discovery_main(dsl, monkeypatch)  # probes amd only, no failures
        raw = json.loads(regional.read_text())
        assert raw["_meta"]["verified"] == "2026-07-01"   # NOT re-stamped
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "verified"
        assert raw["_meta"]["verification"]["arm.generic"]["status"] == "partial"
        assert "arm.generic" in raw  # retained, and honestly un-relabeled

    def test_complete_run_stamps_verified(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        dsl = _import_discover_module()
        regional = self._set_store_dir(csm, monkeypatch, tmp_path)
        _run_discovery_main(dsl, monkeypatch)  # no failures -> returns (exit 0)
        raw = json.loads(regional.read_text())
        assert raw["_meta"]["region"] == "ap-mumbai-1"
        assert raw["_meta"]["verified"]
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "verified"


# ---------------------------------------------------------------------------
# Region derivation + limits-path resolution + table validation
# ---------------------------------------------------------------------------

class TestRegionDerivation:
    def test_full_region_ocid(self):
        from dbx_export.auth import region_from_ocid
        assert region_from_ocid(
            "ocid1.datalake.oc1.ap-mumbai-1.aaaa") == "ap-mumbai-1"

    def test_legacy_airport_code_ocid(self):
        from dbx_export.auth import region_from_ocid
        assert region_from_ocid("ocid1.datalake.oc1.iad.aaaa") == "us-ashburn-1"
        assert region_from_ocid("ocid1.datalake.oc1.bom.aaaa") == "ap-mumbai-1"

    def test_region_maps_never_drift(self):
        # Two REGION_MAP copies exist (dbx_export/auth.py for the exporter,
        # scripts/aidp_executor.py for discovery). Both feed the region-keyed
        # limits store: if they disagree, discovery labels a file with one
        # region name and the exporter resolves another -> guaranteed
        # "missing"/"mismatch" failures. This tripwire keeps them identical.
        from dbx_export.auth import REGION_MAP as exporter_map
        aidp_executor = _import_with_sdk_stubs("aidp_executor",
                                               ("oci", "websocket"))
        assert exporter_map == aidp_executor.REGION_MAP

    def test_discovery_and_exporter_derive_same_region(self):
        from dbx_export.auth import region_from_ocid
        aidp_executor = _import_with_sdk_stubs("aidp_executor",
                                               ("oci", "websocket"))
        for ocid in ("ocid1.datalake.oc1.hyd.x",       # legacy code
                     "ocid1.datalake.oc1.ap-mumbai-1.x"):  # full name
            assert region_from_ocid(ocid) == \
                aidp_executor.get_region_from_ocid(ocid)

    def test_malformed_ocid_raises_in_both_helpers(self):
        # The region keys the persistent limits store — a silent default
        # region (the old "ap-mumbai-1" fallback) could label learned or
        # probed limits with the WRONG region. Both helpers must fail loud.
        from dbx_export.auth import region_from_ocid
        aidp_executor = _import_with_sdk_stubs("aidp_executor",
                                               ("oci", "websocket"))
        for bad in ("ocid1.datalake.oc1", "", "garbage", "a.b.c."):
            with pytest.raises(ValueError, match="malformed lake OCID"):
                region_from_ocid(bad)
            with pytest.raises(ValueError, match="malformed lake OCID"):
                aidp_executor.get_region_from_ocid(bad)


class TestLimitsPathResolution:
    def test_precedence_override_env_regional(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        csm.set_active_region("ap-mumbai-1")
        # 3rd: region-keyed default
        assert csm._limits_path().name == "aidp_shape_limits.ap-mumbai-1.json"
        # 2nd: env var beats region
        monkeypatch.setenv("AIDP_SHAPE_LIMITS_PATH", str(tmp_path / "env.json"))
        assert csm._limits_path().name == "env.json"
        # 1st: --shape-limits-path override beats env
        csm.set_limits_path_override(tmp_path / "flag.json")
        assert csm._limits_path().name == "flag.json"

    def test_no_unscoped_fallback_when_region_known(self, tmp_path, monkeypatch):
        # Even when the unscoped file exists and the regional one doesn't,
        # a region-aware caller must resolve the regional file (created
        # lazily) — regions never share a table.
        from dbx_export import cluster_shape_mapping as csm
        unscoped = tmp_path / "aidp_shape_limits.json"
        unscoped.write_text(json.dumps({"amd.generic": {"ocpus_valid": [1]}}))
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", unscoped)
        assert csm._limits_path(
            region="ap-mumbai-1").name == "aidp_shape_limits.ap-mumbai-1.json"

    def test_committed_table_is_region_keyed(self):
        # The committed store is the us-ashburn-1 file, labeled as such.
        raw = json.loads(VERIFIED_TABLE.read_text())
        assert VERIFIED_TABLE.name == "aidp_shape_limits.us-ashburn-1.json"
        assert raw["_meta"]["region"] == "us-ashburn-1"
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "verified"


class TestCheckLimitsTable:
    def _write(self, tmp_path, monkeypatch, content):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        regional = tmp_path / "aidp_shape_limits.ap-mumbai-1.json"
        if content is not None:
            regional.write_text(content)
        return csm, regional

    def test_ok(self, tmp_path, monkeypatch):
        csm, _ = self._write(tmp_path, monkeypatch, json.dumps(
            {"_meta": {"region": "ap-mumbai-1"},
             "amd.generic": {"ocpus_valid": [1]}}))
        assert csm.check_limits_table("ap-mumbai-1")["status"] == "ok"

    def test_missing(self, tmp_path, monkeypatch):
        csm, _ = self._write(tmp_path, monkeypatch, None)
        assert csm.check_limits_table("ap-mumbai-1")["status"] == "missing"

    def test_mismatch_reported_before_any_conversion(self, tmp_path, monkeypatch):
        csm, _ = self._write(tmp_path, monkeypatch, json.dumps(
            {"_meta": {"region": "us-ashburn-1"},
             "amd.generic": {"ocpus_valid": [1]}}))
        check = csm.check_limits_table("ap-mumbai-1")
        assert check["status"] == "mismatch"
        assert check["table_region"] == "us-ashburn-1"

    def test_unlabeled_requires_adoption(self, tmp_path, monkeypatch):
        csm, _ = self._write(tmp_path, monkeypatch, json.dumps(
            {"amd.generic": {"ocpus_valid": [1]}}))
        assert csm.check_limits_table("ap-mumbai-1")["status"] == "unlabeled"

    def test_corrupt_never_overwritten(self, tmp_path, monkeypatch):
        csm, regional = self._write(tmp_path, monkeypatch, "{not json")
        assert csm.check_limits_table("ap-mumbai-1")["status"] == "corrupt"
        assert regional.read_text() == "{not json"

    def test_empty(self, tmp_path, monkeypatch):
        csm, _ = self._write(tmp_path, monkeypatch, json.dumps(
            {"_meta": {"region": "ap-mumbai-1"}}))
        assert csm.check_limits_table("ap-mumbai-1")["status"] == "empty"


# ---------------------------------------------------------------------------
# Strict mode: per-shape verification, not mere table presence
# ---------------------------------------------------------------------------

class TestUnverifiedShapes:
    def test_verified_shape_passes(self):
        from dbx_export.cluster_shape_mapping import unverified_shapes
        # Committed table (fixture default): amd/arm/intel are verified.
        assert unverified_shapes({"amd.generic", "intel.generic"},
                                 region="us-ashburn-1") == {}

    def test_partial_and_absent_records_are_flagged(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.ap-mumbai-1.json").write_text(json.dumps({
            "_meta": {"region": "ap-mumbai-1",
                      "verification": {"amd.generic": {"status": "partial",
                                                       "source": "self-heal"}}},
            "amd.generic": {"memory_by_ocpu": {"4": [32]}},
        }))
        out = csm.unverified_shapes({"amd.generic", "gpu.a10"},
                                    region="ap-mumbai-1")
        assert out == {"amd.generic": "partial", "gpu.a10": "unverified"}

    def test_corrupt_table_flags_everything(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.ap-mumbai-1.json").write_text("{not json")
        assert csm.unverified_shapes({"amd.generic"}, region="ap-mumbai-1") == {
            "amd.generic": "corrupt-table"}


class TestStrictModeRejectsUnverifiedShapes:
    """Strict mode is enforced at the create CHOKEPOINT (top of every
    attempt in _create_with_limits_heal, on the payload's shapes) — these
    tests drive the real create wrapper end to end."""

    class _Cfg:
        lake_ocid = "ocid1.datalake.oc1.us-ashburn-1.x"

    def _fake(self, accept=True):
        outer = self

        class FakeAidp:
            config = outer._Cfg()
            def __init__(self):
                self.calls = []
            def create_cluster(self, p):
                self.calls.append(p["workerConfig"]["workerShape"])
                assert accept, "create must never be attempted in this test"
                return {"key": "ok"}
        return FakeAidp()

    @staticmethod
    def _payload_for(node_type_id):
        from dbx_export.cluster_converter import convert_dbx_cluster
        return convert_dbx_cluster(
            {"node_type_id": node_type_id, "num_workers": 1},
            "t", prefix="ai_tool").aidp_payload

    def test_gpu_job_rejected_against_committed_table(self):
        # gpu.a10 has NO verification record in the committed table — a GPU
        # job must not pass strict mode just because the table exists.
        main_mod, _ = _import_main_module()
        fake, report = self._fake(accept=False), _Report()
        with pytest.raises(main_mod.StrictLimitsRejected) as exc:
            main_mod._create_cluster_with_intel_fallback(
                fake, self._payload_for("g5.4xlarge"), lambda *a: None,
                report, require_verified_limits=True)
        assert exc.value.offenders == {"gpu.a10": "unverified"}
        assert fake.calls == []  # zero create attempts
        assert any("strict-verified-limits" in e for e in report.errors)

    def test_fully_verified_cpu_job_passes(self):
        main_mod, _ = _import_main_module()
        fake, report = self._fake(), _Report()
        result = main_mod._create_cluster_with_intel_fallback(
            fake, self._payload_for("r5.xlarge"), lambda *a: None,
            report, require_verified_limits=True)
        assert result == {"key": "ok"}
        assert fake.calls == ["intel.generic"]
        assert report.errors == []

    def test_partial_lazy_table_rejected(self, tmp_path, monkeypatch):
        # A table built only by lazy self-healing is marked partial — strict
        # mode must reject it even though the table exists and is labeled.
        from dbx_export import cluster_shape_mapping as csm
        main_mod, _ = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.us-ashburn-1.json").write_text(json.dumps({
            "_meta": {"region": "us-ashburn-1",
                      "verification": {"intel.generic": {
                          "status": "partial", "source": "self-heal"}}},
            "intel.generic": {"memory_by_ocpu": {"2": [16, 32]}},
        }))
        fake = self._fake(accept=False)
        with pytest.raises(main_mod.StrictLimitsRejected) as exc:
            main_mod._create_cluster_with_intel_fallback(
                fake, self._payload_for("r5.xlarge"), lambda *a: None,
                _Report(), require_verified_limits=True)
        assert exc.value.offenders == {"intel.generic": "partial"}
        assert fake.calls == []


class TestStrictModeStaleVerifiedTable:
    """A shape-validation 400 on a strict-approved shape proves the table is
    STALE. Strict mode must not create from single-error knowledge: learn +
    downgrade to partial, but abort with the original 400."""

    class _Cfg:
        lake_ocid = "ocid1.datalake.oc1.us-ashburn-1.x"

    STALE_TABLE = {
        # Discovery once verified amd, but the platform has since changed:
        # the table says 2 OCPU allows 16 GB; the API now demands [32, 64].
        "_meta": {"region": "us-ashburn-1",
                  "verification": {"amd.generic": {"status": "verified",
                                                   "date": "2026-07-01"}}},
        "amd.generic": {"ocpus_valid": [1, 2], "memory_by_ocpu": {"2": [16]}},
    }

    def _fake(self, AidpApiError):
        outer = self

        class FakeAidp:
            config = outer._Cfg()
            def __init__(self):
                self.calls = []
            def create_cluster(self, p):
                cfg = p["workerConfig"]["workerShapeConfig"]
                self.calls.append(dict(cfg))
                if cfg["memoryInGBs"] not in (32, 64):
                    raise AidpApiError(
                        "create_cluster", 400,
                        "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [32, 64].")
                return {"key": "ok"}  # WOULD accept the corrected retry
        return FakeAidp()

    @staticmethod
    def _payload():
        cfg = {"ocpus": 2, "gpus": 0, "memoryInGBs": 16}  # table-valid, API-stale
        return {"displayName": "t",
                "driverConfig": {"driverShape": "amd.generic",
                                 "driverShapeConfig": dict(cfg)},
                "workerConfig": {"workerShape": "amd.generic",
                                 "workerShapeConfig": dict(cfg)}}

    def _setup_table(self, csm, monkeypatch, tmp_path):
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        regional = tmp_path / "aidp_shape_limits.us-ashburn-1.json"
        regional.write_text(json.dumps(self.STALE_TABLE))
        return regional

    def test_strict_aborts_after_one_attempt_and_downgrades(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        regional = self._setup_table(csm, monkeypatch, tmp_path)
        fake, report = self._fake(AidpApiError), _Report()
        with pytest.raises(AidpApiError, match="Valid values are"):
            main_mod._create_cluster_with_intel_fallback(
                fake, self._payload(), lambda *a: None, report,
                require_verified_limits=True)
        assert len(fake.calls) == 1  # NO retry from single-error knowledge
        raw = json.loads(regional.read_text())
        # The learned fact is persisted AND provenance downgraded to partial
        assert raw["amd.generic"]["memory_by_ocpu"]["2"] == [32, 64]
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "partial"
        assert "stale" in raw["_meta"]["verification"]["amd.generic"]["source"]
        assert any("stale table detected" in e for e in report.errors)
        # ...so the NEXT strict run rejects amd up front
        assert csm.unverified_shapes({"amd.generic"},
                                     region="us-ashburn-1") == {
            "amd.generic": "partial"}

    def test_non_strict_still_heals_the_same_scenario(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        regional = self._setup_table(csm, monkeypatch, tmp_path)
        fake = self._fake(AidpApiError)
        result = main_mod._create_cluster_with_intel_fallback(
            fake, self._payload(), lambda *a: None, _Report())
        assert result == {"key": "ok"}
        assert [c["memoryInGBs"] for c in fake.calls] == [16, 32]  # healed
        # Non-strict healing ALSO downgrades stale provenance
        raw = json.loads(regional.read_text())
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "partial"


class TestStrictModeCoversIntelFallback:
    """The intel->amd fallback MUTATES the payload after the caller's strict
    check ran on the Intel shapes — the mutated payload must be re-checked
    before the AMD retry (Intel verified says nothing about AMD)."""

    class _Cfg:
        lake_ocid = "ocid1.datalake.oc1.us-ashburn-1.x"

    def _fake_intel_rejecting(self, AidpApiError):
        outer = self

        class FakeAidp:
            config = outer._Cfg()
            def __init__(self):
                self.calls = []
            def create_cluster(self, p):
                shape = p["workerConfig"]["workerShape"]
                self.calls.append(shape)
                if shape == "intel.generic":
                    raise AidpApiError(
                        "create_cluster", 400,
                        "intel.generic shape is not supported for driver shape")
                return {"key": "ok"}
        return FakeAidp()

    @staticmethod
    def _intel_payload():
        from dbx_export.cluster_converter import convert_dbx_cluster
        return convert_dbx_cluster(
            {"node_type_id": "r5.xlarge", "num_workers": 1},  # Intel entry
            "t", prefix="ai_tool").aidp_payload

    def test_amd_create_never_attempted_when_amd_unverified(self, tmp_path, monkeypatch):
        # Intel verified, AMD partial: strict mode must block the fallback
        # and re-raise the original Intel rejection — zero AMD creates.
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.us-ashburn-1.json").write_text(json.dumps({
            "_meta": {"region": "us-ashburn-1",
                      "verification": {
                          "intel.generic": {"status": "verified", "date": "d"},
                          "amd.generic": {"status": "partial", "source": "self-heal"},
                      }},
            "intel.generic": {"ocpus_valid": [1, 2],
                              "memory_by_ocpu": {"2": [16, 32]}},
            "amd.generic": {"memory_by_ocpu": {"2": [16]}},
        }))
        fake = self._fake_intel_rejecting(AidpApiError)
        report = _Report()
        # The amd retry re-enters the heal chokepoint, which rejects the
        # MUTATED payload's unverified amd shape — surfacing as the typed
        # policy rejection (phase 3 converts it to a REJECTED status; this
        # is the intended improvement over re-raising the Intel API error).
        with pytest.raises(main_mod.StrictLimitsRejected) as exc:
            main_mod._create_cluster_with_intel_fallback(
                fake, self._intel_payload(), lambda *a: None, report,
                require_verified_limits=True)
        assert exc.value.offenders == {"amd.generic": "partial"}
        assert fake.calls == ["intel.generic"]  # AMD create never attempted
        assert any("strict-verified-limits" in e for e in report.errors)

    def test_fallback_succeeds_when_both_verified(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.us-ashburn-1.json").write_text(json.dumps({
            "_meta": {"region": "us-ashburn-1",
                      "verification": {
                          "intel.generic": {"status": "verified", "date": "d"},
                          "amd.generic": {"status": "verified", "date": "d"},
                      }},
            "intel.generic": {"ocpus_valid": [1, 2],
                              "memory_by_ocpu": {"2": [16, 32]}},
            "amd.generic": {"ocpus_valid": [1, 2],
                            "memory_by_ocpu": {"2": [16, 32]}},
        }))
        fake = self._fake_intel_rejecting(AidpApiError)
        result = main_mod._create_cluster_with_intel_fallback(
            fake, self._intel_payload(), lambda *a: None, _Report(),
            require_verified_limits=True)
        assert result == {"key": "ok"}
        assert fake.calls == ["intel.generic", "amd.generic"]

    def test_non_strict_fallback_unchanged(self, tmp_path, monkeypatch):
        # Without strict mode the fallback proceeds regardless of AMD status.
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        fake = self._fake_intel_rejecting(AidpApiError)
        result = main_mod._create_cluster_with_intel_fallback(
            fake, self._intel_payload(), lambda *a: None, _Report())
        assert result == {"key": "ok"}
        assert fake.calls == ["intel.generic", "amd.generic"]


class TestPhase3StrictRejectionHandling:
    """Criterion 2b: BOTH phase-3 catch sites (job_clusters loop AND
    existing_cluster_id loop) must convert StrictLimitsRejected into a
    graceful REJECTED status — the rejection must never escape
    phase3_create_clusters_and_workflows() and kill the export, and no
    workflow may be created on top of the rejection."""

    class _Cfg:
        lake_ocid = "ocid1.datalake.oc1.us-ashburn-1.x"

    def _fakes(self):
        import types
        outer = self

        class FakeAidp:
            config = outer._Cfg()
            def __init__(self):
                self.creates = 0
            def find_cluster_by_name(self, name):
                return None
            def find_workflow_by_name(self, name):
                return None
            def list_clusters(self):
                return []
            def create_cluster(self, payload):
                self.creates += 1
                raise AssertionError("create must never be attempted")

        class FakeDbx:
            def get_cluster(self, cid):
                # GPU spec: gpu.a10 has no verification record -> strict
                # rejects it at the chokepoint.
                return {"cluster_name": f"ex_{cid}",
                        "node_type_id": "g5.4xlarge", "num_workers": 1}

        def graph_for(settings):
            node = types.SimpleNamespace(
                job_def={"settings": settings}, fetch_error=None)
            return types.SimpleNamespace(jobs={"1": node}, files={})

        return FakeAidp(), FakeDbx(), graph_for

    def _run_phase3(self, main_mod, aidp, dbx, graph):
        from dbx_export.report import Report
        report = Report(run_id="t", dbx_root_job_id="1",
                        target_base="/x", prefix="ai_tool")
        # Must return normally — a StrictLimitsRejected escaping here would
        # terminate the whole export instead of degrading to REJECTED.
        main_mod.phase3_create_clusters_and_workflows(
            aidp=aidp, dbx=dbx, graph=graph,
            nb_target_paths={}, uri_to_aidp={},
            target_base="/x", prefix="ai_tool",
            overwrite_workflow=False, cluster_override_key=None,
            report=report, require_verified_limits=True)
        return report

    def test_job_clusters_site_converts_to_rejected(self):
        main_mod, _ = _import_main_module()
        aidp, dbx, graph_for = self._fakes()
        graph = graph_for({
            "name": "job_a",
            "job_clusters": [{"job_cluster_key": "jc1",
                              "new_cluster": {"node_type_id": "g5.4xlarge",
                                              "num_workers": 1}}],
            "tasks": [],
        })
        report = self._run_phase3(main_mod, aidp, dbx, graph)
        assert aidp.creates == 0
        job = report.jobs[0]
        assert "REJECTED (strict: unverified shape limits)" in job.cluster_status
        # cluster_create_failed + no resolvable cluster -> the workflow is
        # never created on top of the rejection.
        assert job.status == "FAILED"
        assert job.failure_reason == "no_cluster_available"

    def test_existing_cluster_site_converts_to_rejected(self):
        main_mod, _ = _import_main_module()
        aidp, dbx, graph_for = self._fakes()
        graph = graph_for({
            "name": "job_b",
            "job_clusters": [],
            "tasks": [{"task_key": "t1", "existing_cluster_id": "c-123"}],
        })
        report = self._run_phase3(main_mod, aidp, dbx, graph)
        assert aidp.creates == 0
        job = report.jobs[0]
        # This loop's message spells out that the rejection is about CREATING
        # the missing AIDP counterpart, not about reusing an existing cluster.
        assert "REJECTED (strict: creating the missing AIDP counterpart" \
            in job.cluster_status
        assert job.status == "FAILED"
        assert job.failure_reason == "no_cluster_available"


class TestStartupGateScope:
    """The startup table gate must only apply to runs that can create
    clusters — --notebook-only and --cluster-key never consume limits."""

    @staticmethod
    def _args(**kw):
        import types
        base = dict(notebook_only=False, cluster_key=None,
                    shape_limits_path=None, require_verified_limits=False,
                    lake_ocid="ocid1.datalake.oc1.ap-mumbai-1.x",
                    workspace_id="w")
        base.update(kw)
        return types.SimpleNamespace(**base)

    def _with_mismatched_table(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        (tmp_path / "aidp_shape_limits.ap-mumbai-1.json").write_text(json.dumps({
            "_meta": {"region": "us-ashburn-1"},
            "amd.generic": {"ocpus_valid": [1]},
        }))

    def test_mismatch_fails_cluster_creating_run(self, tmp_path, monkeypatch):
        main_mod, _ = _import_main_module()
        self._with_mismatched_table(tmp_path, monkeypatch)
        rc = main_mod._limits_startup_gate(self._args(), "ap-mumbai-1")
        assert rc == main_mod.ExitCode.BAD_ARGS

    def test_notebook_only_skips_gate(self, tmp_path, monkeypatch):
        main_mod, _ = _import_main_module()
        self._with_mismatched_table(tmp_path, monkeypatch)
        assert main_mod._limits_startup_gate(
            self._args(notebook_only=True), "ap-mumbai-1") is None

    def test_cluster_key_skips_gate(self, tmp_path, monkeypatch):
        main_mod, _ = _import_main_module()
        self._with_mismatched_table(tmp_path, monkeypatch)
        assert main_mod._limits_startup_gate(
            self._args(cluster_key="existing-key"), "ap-mumbai-1") is None

    def test_missing_table_strict_fails(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        main_mod, _ = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        rc = main_mod._limits_startup_gate(
            self._args(require_verified_limits=True), "ap-mumbai-1")
        assert rc == main_mod.ExitCode.BAD_ARGS

    def test_missing_table_lazy_continues(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        main_mod, _ = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        assert main_mod._limits_startup_gate(self._args(), "ap-mumbai-1") is None


# ---------------------------------------------------------------------------
# Runtime self-heal must not contaminate another region's table
# ---------------------------------------------------------------------------

class TestSelfHealRegionProtection:
    ASHBURN = {"_meta": {"region": "us-ashburn-1"},
               "amd.generic": {"ocpus_valid": [1, 2, 4],
                               "memory_by_ocpu": {"1": [16, 32]}}}

    @staticmethod
    def _payload(ocpus=4, mem=16):
        cfg = {"ocpus": ocpus, "gpus": 0, "memoryInGBs": mem}
        return {"displayName": "t",
                "driverConfig": {"driverShape": "amd.generic",
                                 "driverShapeConfig": dict(cfg)},
                "workerConfig": {"workerShape": "amd.generic",
                                 "workerShapeConfig": dict(cfg)}}

    def test_regional_default_never_touches_other_regions_table(
            self, tmp_path, monkeypatch):
        # Mumbai run with the region-keyed default: learned values go to the
        # Mumbai regional file (created lazily, marked partial); an Ashburn
        # table in the same store dir stays byte-identical.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        ashburn = tmp_path / "aidp_shape_limits.us-ashburn-1.json"
        ashburn.write_text(json.dumps(self.ASHBURN))
        before = ashburn.read_text()

        payload = self._payload()
        lines = learn_limits_and_renormalize(
            payload,
            "Invalid executorShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].",
            region="ap-mumbai-1")
        assert lines
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 32
        regional = tmp_path / "aidp_shape_limits.ap-mumbai-1.json"
        raw = json.loads(regional.read_text())  # lazily created
        assert raw["_meta"]["region"] == "ap-mumbai-1"
        assert raw["_meta"]["verification"]["amd.generic"]["status"] == "partial"
        assert raw["amd.generic"]["memory_by_ocpu"]["4"] == [32, 64, 128]
        assert ashburn.read_text() == before  # other region untouched

    def test_explicit_mismatched_path_heals_in_memory_only(self, tmp_path, monkeypatch):
        # Belt-and-braces: an EXPLICITLY configured file labeled for another
        # region — the payload is still fixed, the file never modified.
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        cfg = tmp_path / "limits.json"
        cfg.write_text(json.dumps(self.ASHBURN))
        monkeypatch.setenv("AIDP_SHAPE_LIMITS_PATH", str(cfg))
        before = cfg.read_text()

        payload = self._payload()
        lines = learn_limits_and_renormalize(
            payload,
            "Invalid executorShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].",
            region="ap-mumbai-1")
        assert lines  # payload mutated -> retry justified
        assert payload["workerConfig"]["workerShapeConfig"]["memoryInGBs"] == 32
        assert any("IN MEMORY ONLY" in ln for ln in lines)
        assert cfg.read_text() == before  # table untouched

    def test_matching_region_persists(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        from dbx_export.cluster_converter import learn_limits_and_renormalize
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        regional = tmp_path / "aidp_shape_limits.us-ashburn-1.json"
        regional.write_text(json.dumps(self.ASHBURN))
        payload = self._payload()
        lines = learn_limits_and_renormalize(
            payload,
            "Invalid executorShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].",
            region="us-ashburn-1")
        assert lines
        raw = json.loads(regional.read_text())
        assert raw["amd.generic"]["memory_by_ocpu"]["4"] == [32, 64, 128]

    def test_create_wrapper_derives_region_from_client(self, tmp_path, monkeypatch):
        # End-to-end through the create wrapper: a fake client carrying a
        # Mumbai lake OCID heals into the MUMBAI regional file; the Ashburn
        # table in the store dir is never touched.
        from dbx_export import cluster_shape_mapping as csm
        main_mod, AidpApiError = _import_main_module()
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH",
                            tmp_path / "aidp_shape_limits.json")
        cfg = tmp_path / "aidp_shape_limits.us-ashburn-1.json"
        cfg.write_text(json.dumps(self.ASHBURN))
        before = cfg.read_text()

        class _Cfg:
            lake_ocid = "ocid1.datalake.oc1.ap-mumbai-1.x"

        class FakeAidp:
            config = _Cfg()
            def __init__(self):
                self.calls = []
            def create_cluster(self, p):
                cfg_w = p["workerConfig"]["workerShapeConfig"]
                self.calls.append(dict(cfg_w))
                if cfg_w["memoryInGBs"] not in (32, 64, 128):
                    raise AidpApiError(
                        "create_cluster", 400,
                        "Invalid executorShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128].")
                return {"key": "ok"}

        fake = FakeAidp()
        result = main_mod._create_cluster_with_intel_fallback(
            fake, self._payload(), lambda *a: None, _Report())
        assert result == {"key": "ok"}
        assert len(fake.calls) == 2  # healed once
        assert cfg.read_text() == before  # Ashburn table never contaminated
        # Learned limits landed in the Mumbai regional file, marked partial
        # ("a missing table can be built incrementally from create errors").
        regional = json.loads(
            (tmp_path / "aidp_shape_limits.ap-mumbai-1.json").read_text())
        assert regional["_meta"]["region"] == "ap-mumbai-1"
        assert regional["_meta"]["verification"]["amd.generic"]["status"] == "partial"
        assert regional["amd.generic"]["memory_by_ocpu"]["4"] == [32, 64, 128]


# ---------------------------------------------------------------------------
# Async DELETE (202) must be confirmed, not assumed
# ---------------------------------------------------------------------------

class TestAsyncDeleteConfirmation:
    SESSION = {"base": "https://x", "lake": "l", "ws": "w", "signer": None}

    def test_202_then_deleting_then_404_is_confirmed(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(202))
        gets = [
            _FakeResponse(200, json_body={"state": "DELETING"}),
            _FakeResponse(404),
        ]
        monkeypatch.setattr(dsl.requests, "get", lambda url, **kw: gets.pop(0))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl._delete_cluster_with_retry(self.SESSION, "k1") is True

    def test_202_never_confirmed_returns_false(self, monkeypatch):
        # Async acceptance whose deletion never completes must NOT be
        # reported as cleaned — the cluster remains billable.
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl, "DELETE_RETRY_BUDGET_SEC", 0)
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(202))
        monkeypatch.setattr(dsl.requests, "get",
                            lambda url, **kw: _FakeResponse(
                                200, json_body={"state": "DELETING"}))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl._delete_cluster_with_retry(self.SESSION, "k1") is False

    def test_202_confirmed_by_terminal_state(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "delete",
                            lambda url, **kw: _FakeResponse(202))
        monkeypatch.setattr(dsl.requests, "get",
                            lambda url, **kw: _FakeResponse(
                                200, json_body={"state": "DELETED"}))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        assert dsl._delete_cluster_with_retry(self.SESSION, "k1") is True


# ---------------------------------------------------------------------------
# Discovery: partial runs must not erase verified limits
# ---------------------------------------------------------------------------

class TestDiscoveryPartialRuns:
    def test_merge_preserves_unverified_ocpu_lists(self):
        dsl = _import_discover_module()
        limits = {"amd.generic": {
            "ocpus_valid": [1, 2],
            "memory_by_ocpu": {"1": [16, 32], "2": [16, 32, 64]},  # verified
        }}
        # A partial run that only re-verified OCPU 1 (OCPU 2 probe failed)
        dsl.merge_shape_entry(limits, "amd.generic", {
            "ocpus_valid": [1, 2], "memory_by_ocpu": {"1": [16, 32, 48]}})
        assert limits["amd.generic"]["memory_by_ocpu"]["1"] == [16, 32, 48]  # updated
        assert limits["amd.generic"]["memory_by_ocpu"]["2"] == [16, 32, 64]  # KEPT

    def test_merge_adds_new_shape(self):
        dsl = _import_discover_module()
        limits = {}
        dsl.merge_shape_entry(limits, "arm.generic", {
            "ocpus_valid": [2], "memory_by_ocpu": {"2": [16]}})
        assert limits["arm.generic"]["memory_by_ocpu"]["2"] == [16]

    def test_discover_shape_reports_failed_probes(self, monkeypatch):
        dsl = _import_discover_module()

        def fake_probe(session_args, shape, ocpus, memory_gb):
            if ocpus == dsl.INVALID_OCPUS:
                return 400, "Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2]."
            if ocpus == 1:
                return 400, "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [16, 32]."
            return 429, "TooManyRequests"  # OCPU-2 probe throttled past retries
        monkeypatch.setattr(dsl, "probe", fake_probe)
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)

        entry, failed = dsl.discover_shape(
            {"base": "x", "lake": "l", "ws": "w", "signer": None}, "amd.generic")
        assert entry["memory_by_ocpu"] == {"1": [16, 32]}
        assert failed == [2]  # explicitly flagged, not silently skipped

    def test_exhausted_connection_is_a_failure_not_an_accept(self, monkeypatch):
        # probe() returns (0, "connection error: ...") when every retry
        # failed. Status 0 must NOT be classified as an accepted create —
        # the old `status < 300` check sent it into cluster-cleanup, which
        # then falsely aborted claiming a probe cluster may exist.
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl, "probe",
                            lambda *a: (0, "connection error: total outage"))
        monkeypatch.setattr(
            dsl, "cleanup_probe_cluster",
            lambda *a: pytest.fail("cleanup must not run for status 0"))
        entry, failed = dsl.discover_shape(
            {"base": "x", "lake": "l", "ws": "w", "signer": None}, "amd.generic")
        assert entry == {}
        assert failed == ["ocpus-list"]  # unverified, no abort, no cleanup

    def test_exhausted_connection_on_memory_probe_flags_that_ocpu(self, monkeypatch):
        dsl = _import_discover_module()
        def fake_probe(session_args, shape, ocpus, memory_gb):
            if ocpus == dsl.INVALID_OCPUS:
                return 400, "Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2]."
            if ocpus == 1:
                return 400, "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [16, 32]."
            return 0, "connection error: total outage"
        monkeypatch.setattr(dsl, "probe", fake_probe)
        monkeypatch.setattr(
            dsl, "cleanup_probe_cluster",
            lambda *a: pytest.fail("cleanup must not run for status 0"))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        entry, failed = dsl.discover_shape(
            {"base": "x", "lake": "l", "ws": "w", "signer": None}, "amd.generic")
        assert entry["memory_by_ocpu"] == {"1": [16, 32]}
        assert failed == [2]

    def test_probe_retries_transient_statuses(self, monkeypatch):
        dsl = _import_discover_module()
        responses = [_FakeResponse(429, "throttled"),
                     _FakeResponse(503, "hiccup"),
                     _FakeResponse(400, "Valid values are: [16, 32].")]
        calls = []
        monkeypatch.setattr(dsl.requests, "post",
                            lambda url, **kw: calls.append(url) or responses.pop(0))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        status, text = dsl.probe(
            {"base": "x", "lake": "l", "ws": "w", "signer": None}, "amd.generic", 2, 17)
        assert status == 400 and "Valid values" in text
        assert len(calls) == 3

    def test_probe_returns_last_error_when_retries_exhausted(self, monkeypatch):
        dsl = _import_discover_module()
        monkeypatch.setattr(dsl.requests, "post",
                            lambda url, **kw: _FakeResponse(429, "still throttled"))
        monkeypatch.setattr(dsl.time, "sleep", lambda s: None)
        status, text = dsl.probe(
            {"base": "x", "lake": "l", "ws": "w", "signer": None}, "amd.generic", 2, 17)
        assert status == 429 and "throttled" in text


# ---------------------------------------------------------------------------
# Create wrapper: bounded multi-cycle limits healing
# ---------------------------------------------------------------------------

def _import_main_module():
    main_mod = _import_with_sdk_stubs(
        "dbx_export.__main__", ("oci", "websocket", "requests"))
    from dbx_export.aidp_client import AidpApiError
    return main_mod, AidpApiError


class _Report:
    def __init__(self):
        self.errors = []


def _gpu_payload(shape="gpu.a10", ocpus=4, mem=48):
    cfg = {"ocpus": ocpus, "gpus": 1, "memoryInGBs": mem}
    return {"displayName": "ai_tool_x",
            "driverConfig": {"driverShape": shape, "driverShapeConfig": dict(cfg)},
            "workerConfig": {"workerShape": shape, "workerShapeConfig": dict(cfg)}}


class TestCreateWithLimitsHeal:
    def test_two_cycle_convergence_for_unknown_shape(self, tmp_path, monkeypatch):
        # AIDP validates OCPUs before memory: an unknown shape needs cycle 1
        # (learn OCPU list) AND cycle 2 (learn memory list for the new count).
        # The old wrapper granted only one cycle — the memory 400 escaped.
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        main_mod, AidpApiError = _import_main_module()

        class FakeAidp:
            def __init__(self):
                self.calls = []
            def create_cluster(self, payload):
                cfg = payload["workerConfig"]["workerShapeConfig"]
                self.calls.append(dict(cfg))
                if cfg["ocpus"] not in (15, 30):
                    raise AidpApiError("create_cluster", 400,
                        "Invalid driverShapeConfig.ocpus.  Valid values are: [15, 30].")
                if cfg["memoryInGBs"] not in (240, 480):
                    raise AidpApiError("create_cluster", 400,
                        "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [240, 480].")
                return {"key": "ok"}

        from dbx_export.report import Report
        fake, report = FakeAidp(), Report(run_id="t", dbx_root_job_id="j", target_base="/x", prefix="ai_tool")
        result = main_mod._create_cluster_with_intel_fallback(
            fake, _gpu_payload(), lambda *a: None, report)
        assert result == {"key": "ok"}
        assert [ (c["ocpus"], c["memoryInGBs"]) for c in fake.calls ] == [
            (4, 48), (15, 48), (15, 240)]
        # both learned lists persisted for future runs
        saved = json.loads((tmp_path / "limits.json").read_text())
        assert saved["gpu.a10"]["ocpus_valid"] == [15, 30]
        assert saved["gpu.a10"]["memory_by_ocpu"]["15"] == [240, 480]
        assert len(report.errors) == 2  # one entry per heal cycle
        # A SUCCESSFUL recovery must be counted as warnings, never errors.
        summary = report.summary()
        assert summary["errors"] == 0
        assert summary["warnings"] == 2

    def test_non_limits_error_raises_immediately(self, tmp_path, monkeypatch):
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        main_mod, AidpApiError = _import_main_module()

        class FakeAidp:
            def __init__(self):
                self.calls = []
            def create_cluster(self, payload):
                self.calls.append(1)
                raise AidpApiError("create_cluster", 404, "NotAuthorizedOrNotFound")

        fake = FakeAidp()
        with pytest.raises(AidpApiError):
            main_mod._create_cluster_with_intel_fallback(
                fake, _gpu_payload(), lambda *a: None, _Report())
        assert len(fake.calls) == 1  # no blind retries

    def test_heal_cycle_cap_stops_pathological_loops(self, tmp_path, monkeypatch):
        # An API that keeps moving the goalposts (always a new learnable list)
        # must be stopped by MAX_LIMITS_HEAL_CYCLES, not loop forever.
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        main_mod, AidpApiError = _import_main_module()

        class FakeAidp:
            def __init__(self):
                self.calls = []
            def create_cluster(self, payload):
                cfg = payload["workerConfig"]["workerShapeConfig"]
                self.calls.append(dict(cfg))
                raise AidpApiError("create_cluster", 400,
                    f"Invalid driverShapeConfig.memoryInGBs.  "
                    f"Valid values are: [{cfg['memoryInGBs'] + 16}].")

        fake = FakeAidp()
        with pytest.raises(AidpApiError):
            main_mod._create_cluster_with_intel_fallback(
                fake, _gpu_payload(), lambda *a: None, _Report())
        assert len(fake.calls) == main_mod.MAX_LIMITS_HEAL_CYCLES + 1

    def test_intel_fallback_replaces_all_shape_selectors(self, tmp_path, monkeypatch):
        # Uses a REAL convert_dbx_cluster() payload — which carries
        # driverConfig.driverNodeType in addition to driverShape/workerShape/
        # nodeType. The fallback must replace ALL of them; leaving
        # driverNodeType="intel.generic" sends an internally inconsistent
        # retry (AMD shape fields alongside an Intel selector).
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        main_mod, AidpApiError = _import_main_module()
        from dbx_export.cluster_converter import convert_dbx_cluster
        from dbx_export.report import Report

        payload = convert_dbx_cluster(
            {"node_type_id": "r5.xlarge", "num_workers": 1},  # Intel catalog entry
            "t", prefix="ai_tool").aidp_payload
        assert payload["driverConfig"]["driverNodeType"] == "intel.generic"  # precondition

        class FakeAidp:
            def __init__(self):
                self.calls = []
            def create_cluster(self, p):
                self.calls.append(json.loads(json.dumps(p)))  # deep snapshot
                if "intel.generic" in json.dumps(p):
                    raise AidpApiError(
                        "create_cluster", 400,
                        "intel.generic shape is not supported for driver shape")
                return {"key": "ok"}

        fake = FakeAidp()
        report = Report(run_id="t", dbx_root_job_id="j",
                        target_base="/x", prefix="ai_tool")
        result = main_mod._create_cluster_with_intel_fallback(
            fake, payload, lambda *a: None, report)
        assert result == {"key": "ok"}
        assert len(fake.calls) == 2
        retry = fake.calls[1]
        assert "intel.generic" not in json.dumps(retry)  # NO selector left behind
        assert retry["driverConfig"]["driverNodeType"] == "amd.generic"
        assert retry["driverConfig"]["driverShape"] == "amd.generic"
        assert retry["workerConfig"]["workerShape"] == "amd.generic"
        assert retry["nodeType"] == "amd.generic"

    def test_intel_fallback_retry_is_heal_capable(self, tmp_path, monkeypatch):
        # After the intel->amd shape-name swap, a limits 400 on the
        # substituted payload must still self-heal (was a bare retry before).
        from dbx_export import cluster_shape_mapping as csm
        monkeypatch.setattr(csm, "LIMITS_CONFIG_PATH", tmp_path / "limits.json")
        main_mod, AidpApiError = _import_main_module()

        class FakeAidp:
            def __init__(self):
                self.calls = []
            def create_cluster(self, payload):
                shape = payload["workerConfig"]["workerShape"]
                cfg = payload["workerConfig"]["workerShapeConfig"]
                self.calls.append((shape, cfg["memoryInGBs"]))
                if shape == "intel.generic":
                    raise AidpApiError("create_cluster", 400,
                        "intel.generic shape is not supported for driver shape")
                if cfg["memoryInGBs"] not in (16, 32, 64):
                    raise AidpApiError("create_cluster", 400,
                        "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [16, 32, 64].")
                return {"key": "ok"}

        from dbx_export.report import Report
        payload = _gpu_payload(shape="intel.generic", ocpus=2, mem=17)
        payload["workerConfig"]["workerShapeConfig"]["gpus"] = 0
        payload["driverConfig"]["driverShapeConfig"]["gpus"] = 0
        fake, report = FakeAidp(), Report(run_id="t", dbx_root_job_id="j", target_base="/x", prefix="ai_tool")
        result = main_mod._create_cluster_with_intel_fallback(
            fake, payload, lambda *a: None, report)
        assert result == {"key": "ok"}
        assert fake.calls == [("intel.generic", 17),
                              ("amd.generic", 17), ("amd.generic", 32)]
        assert any("shape-fallback" in e for e in report.errors)
        assert any("shape-limits-learned" in e for e in report.errors)
        # Successful recoveries are warnings, not errors.
        summary = report.summary()
        assert summary["errors"] == 0
        assert summary["warnings"] == 2


# ---------------------------------------------------------------------------
# Sanity: EVERY catalog entry converts to a valid combo via the real path
# ---------------------------------------------------------------------------

def test_every_catalog_entry_converts_onto_valid_combos():
    """Sweep the entire node-type catalog through convert_dbx_cluster and
    assert each CPU shape lands on an AIDP-valid (OCPU, memory) combo.
    Catches both catalog gaps (tiny-default fallback) and normalization
    regressions in one pass. GPU entries are skipped — gpu.a10 has no
    validity table yet and passes through unvalidated by design."""
    from dbx_export.node_type_catalog import DBX_NODE_CATALOG
    limits = load_shape_limits()
    for node_type, entry in DBX_NODE_CATALOG.items():
        if entry["arch"] == "GPU":
            continue
        shape, cfg = _convert_worker(node_type)
        rules = limits[shape]
        assert cfg["ocpus"] in rules["ocpus_valid"], (node_type, shape, cfg)
        assert cfg["memoryInGBs"] in rules["memory_by_ocpu"][str(cfg["ocpus"])], (
            node_type, shape, cfg)
