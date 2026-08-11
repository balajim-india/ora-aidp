"""Tests for the aggressive-autoscale defaults in RECOMMENDED_SPARK_CONFIG.

These 6 spark.aidp.compute.autoscale.* keys are injected into every migrated
cluster's create payload as tier-1 defaults (they never exist on a DBX source,
so nothing clobbers them). This pins:
  1. the exact keys + values in RECOMMENDED_SPARK_CONFIG,
  2. the AGGRESSIVE_AUTOSCALE_KEYS constant stays in sync with the dict,
  3. tier-1 injection into the converted cluster payload,
  4. three-tier merge resolution when a source cluster explicitly sets a key,
  5. the AIDP_NO_AGGRESSIVE_AUTOSCALE opt-out.
"""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))  # for dbx_export

from dbx_export.cluster_converter import (  # noqa: E402
    AGGRESSIVE_AUTOSCALE_KEYS,
    RECOMMENDED_SPARK_CONFIG,
    aggressive_autoscale_disabled,
    convert_dbx_cluster,
)

# The exact aggressive-autoscale defaults this PR restores.
EXPECTED_AUTOSCALE = {
    "spark.aidp.compute.autoscale.schedulerBacklogTimeoutSeconds":          "1",
    "spark.aidp.compute.autoscale.sustainedSchedulerBacklogTimeoutSeconds": "1",
    "spark.aidp.compute.autoscale.allocation.batchDelayMillis":             "1000",
    "spark.aidp.compute.autoscale.allocation.batchSize":                    "10",
    "spark.aidp.compute.autoscale.allocation.maxPendingPods":               "60",
    "spark.aidp.compute.autoscale.executorIdleTimeoutSeconds":              "600",
}


def _spark_conf(spec):
    """Run the real production conversion and return the payload's spark configs."""
    payload = convert_dbx_cluster(spec, "test-cluster", prefix="ai_tool").aidp_payload
    return payload["clusterRuntimeConfig"]["sparkAdvancedConfigurations"]


# ── 1. exact keys + values in the source-of-truth dict ──────────────────────

def test_recommended_config_has_all_six_autoscale_defaults():
    for key, value in EXPECTED_AUTOSCALE.items():
        assert RECOMMENDED_SPARK_CONFIG.get(key) == value, key
    # values are strings (dict is str->str) — a raw int would break the API
    assert all(isinstance(RECOMMENDED_SPARK_CONFIG[k], str) for k in EXPECTED_AUTOSCALE)


# ── 2. the keys constant stays in sync with the dict ────────────────────────

def test_autoscale_keys_constant_matches_dict():
    assert set(AGGRESSIVE_AUTOSCALE_KEYS) == set(EXPECTED_AUTOSCALE)
    assert set(AGGRESSIVE_AUTOSCALE_KEYS) <= set(RECOMMENDED_SPARK_CONFIG)


# ── 3. tier-1 injection: empty source config → all 6 present ────────────────

def test_autoscale_defaults_injected_as_tier1():
    conf = _spark_conf({"node_type_id": "m5.xlarge"})  # no spark_conf on source
    for key, value in EXPECTED_AUTOSCALE.items():
        assert conf.get(key) == value, key


def test_autoscale_defaults_survive_a_source_with_unrelated_confs():
    conf = _spark_conf({
        "node_type_id": "m5.xlarge",
        "spark_conf": {"spark.sql.shuffle.partitions": "800"},
    })
    for key, value in EXPECTED_AUTOSCALE.items():
        assert conf.get(key) == value, key
    assert conf["spark.sql.shuffle.partitions"] == "800"  # source value preserved


# ── 4. three-tier merge: an explicit source value wins (tier-2) ─────────────

def test_source_value_overrides_autoscale_default():
    # A source cluster that explicitly sets a valid int for one autoscale key
    # keeps the customer value (the auto-heal merge only replaces MALFORMED
    # values, not deliberate overrides).
    key = "spark.aidp.compute.autoscale.executorIdleTimeoutSeconds"
    conf = _spark_conf({
        "node_type_id": "m5.xlarge",
        "spark_conf": {key: "120"},
    })
    assert conf[key] == "120"                       # customer override kept
    # the other five defaults still fill in
    for k, v in EXPECTED_AUTOSCALE.items():
        if k != key:
            assert conf.get(k) == v, k


# ── 5. opt-out via env ──────────────────────────────────────────────────────

def test_opt_out_env_removes_autoscale_defaults(monkeypatch):
    monkeypatch.setenv("AIDP_NO_AGGRESSIVE_AUTOSCALE", "1")
    assert aggressive_autoscale_disabled() is True
    conf = _spark_conf({"node_type_id": "m5.xlarge"})
    for key in EXPECTED_AUTOSCALE:
        assert key not in conf, f"{key} should be skipped when opted out"
    # non-autoscale perf defaults still injected
    assert conf.get("spark.serializer") == RECOMMENDED_SPARK_CONFIG["spark.serializer"]


def test_opt_out_default_off(monkeypatch):
    monkeypatch.delenv("AIDP_NO_AGGRESSIVE_AUTOSCALE", raising=False)
    assert aggressive_autoscale_disabled() is False
    conf = _spark_conf({"node_type_id": "m5.xlarge"})
    assert all(k in conf for k in EXPECTED_AUTOSCALE)
