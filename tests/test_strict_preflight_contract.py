import json
import os
import sys
from types import SimpleNamespace

import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))

import job_migrate as jm
from cluster_session import ClusterSession


def test_task_scope_rejects_unknown_only_task():
    job = {"tasks": [{"task_key": "CacheEmbeddings"}, {"task_key": "Scoring"}]}
    with pytest.raises(jm.StrictPreflightError, match="match no task"):
        jm.validate_requested_task_scope(job, "", ["TypoScoring"])


def test_task_scope_selects_only_final_task():
    job = {"tasks": [{"task_key": "CacheEmbeddings"}, {"task_key": "Scoring"}]}
    assert jm.validate_requested_task_scope(job, "Scoring", ["Scoring"]) == [
        "Scoring"
    ]


def test_parameter_values_are_normalized_to_strings():
    job = {
        "parameters": {"timestamp": 123, "missing": None},
        "tasks": [{"task_key": "Scoring", "base_parameters": {"flag": True}}],
    }
    jm.normalize_job_parameter_strings(job)
    assert job["parameters"] == {"timestamp": "123", "missing": ""}
    assert job["tasks"][0]["base_parameters"] == {"flag": "True"}


def test_empty_bucket_mapping_fails_before_cluster_execution():
    with pytest.raises(jm.StrictPreflightError, match="empty or invalid"):
        jm._aidp_compat_bucket_bootstrap_code({})


def test_runtime_bucket_bootstrap_hydrates_alias_and_emits_pass(monkeypatch):
    code = jm._aidp_compat_bucket_bootstrap_code({
        "oci-nfs-datascience-feature-bucket": "bmhoofc0wv5e"
    })
    namespace = {"spark": SimpleNamespace(version="3.5.0")}
    exec(code, namespace)

    import aidp_compat.s3_compat as s3_compat

    assert s3_compat._bucket_map["nfs-datascience-feature-bucket"] == {
        "oci_bucket": "oci-nfs-datascience-feature-bucket",
        "namespace": "bmhoofc0wv5e",
    }


def test_strict_result_requires_pass_marker():
    with pytest.raises(jm.StrictPreflightError, match="did not pass"):
        jm.assert_strict_preflight_result({
            "status": "ok",
            "outputs": [{"type": "stream", "text": "no marker"}],
        })


def test_reconnect_bootstrap_requires_pass_marker():
    strict_code = 'print({"strict_preflight": "PASS"})'
    missing = {"status": "ok", "outputs": []}
    present = {
        "status": "ok",
        "outputs": [{
            "type": "stream",
            "text": json.dumps({"strict_preflight": "PASS"}),
        }],
    }
    assert not ClusterSession._bootstrap_result_passed(strict_code, missing)
    assert ClusterSession._bootstrap_result_passed(strict_code, present)
