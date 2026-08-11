import json

from scripts import job_migrate as jm


class _Params:
    pass


class _Oidl:
    def __init__(self):
        self.parameters = _Params()


def _exec_bridge(tmp_path):
    namespace = {"oidlUtils": _Oidl()}
    exec(jm.build_oidlutils_bridge_snippet(str(tmp_path), "job"), namespace)
    return namespace


def test_new_job_launch_clears_stale_task_values(tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    task_values = job_dir / "task_values.json"
    task_values.write_text(
        json.dumps({"scoring_timestamp": "stale"}), encoding="utf-8"
    )

    jm.reset_task_value_store(str(tmp_path), "job")

    assert json.loads(task_values.read_text(encoding="utf-8")) == {}


def test_scoped_rerun_reads_manifest_parameter_after_reset(tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    (job_dir / "task_values.json").write_text(
        json.dumps({"scoring_timestamp": "stale"}), encoding="utf-8"
    )
    (job_dir / "manifest_params.json").write_text(
        json.dumps({"scoring_timestamp": "1785906709621687"}),
        encoding="utf-8",
    )

    jm.reset_task_value_store(str(tmp_path), "job")
    namespace = _exec_bridge(tmp_path)

    assert namespace["oidlUtils"].parameters.getParameter(
        "scoring_timestamp", ""
    ) == "1785906709621687"


def test_producer_value_survives_bootstrap_reconnect(tmp_path):
    jm.reset_task_value_store(str(tmp_path), "job")
    namespace = _exec_bridge(tmp_path)
    namespace["oidlUtils"].parameters.setTaskValue(
        "scoring_timestamp", 1786000000000000
    )

    recycled = _exec_bridge(tmp_path)

    assert recycled["oidlUtils"].parameters.getParameter(
        "scoring_timestamp", ""
    ) == "1786000000000000"


def test_reset_removes_legacy_run_seed_state(tmp_path):
    job_dir = tmp_path / "job"
    job_dir.mkdir()
    legacy = job_dir / "task_values_seed_state.json"
    legacy.write_text(json.dumps({"token": "legacy"}), encoding="utf-8")

    jm.reset_task_value_store(str(tmp_path), "job")

    assert not legacy.exists()
