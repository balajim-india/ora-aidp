from dbx_export.cluster_converter import (
    ARM_ARROW_CONFIG_KEY,
    ARM_ARROW_CONFIG_VALUE,
    convert_dbx_cluster,
)


def _spark_conf(node_type, source_value=None):
    spec = {"node_type_id": node_type, "num_workers": 1}
    if source_value is not None:
        spec["spark_conf"] = {ARM_ARROW_CONFIG_KEY: source_value}
    conversion = convert_dbx_cluster(spec, "arrow-policy", prefix="ai_tool")
    conf = conversion.aidp_payload["clusterRuntimeConfig"][
        "sparkAdvancedConfigurations"
    ]
    return conversion, conf


def test_arm_cluster_forces_arrow_off_when_source_is_missing():
    conversion, conf = _spark_conf("r6g.xlarge")

    assert conversion.aidp_payload["driverConfig"]["driverShape"] == "arm.generic"
    assert conversion.aidp_payload["workerConfig"]["workerShape"] == "arm.generic"
    assert conf[ARM_ARROW_CONFIG_KEY] == ARM_ARROW_CONFIG_VALUE


def test_arm_cluster_overrides_explicit_source_true_and_reports_it():
    conversion, conf = _spark_conf("r6g.xlarge", "true")

    assert conf[ARM_ARROW_CONFIG_KEY] == "false"
    assert any(
        key == ARM_ARROW_CONFIG_KEY
        and old == "true"
        and "ARM runtime compatibility" in reason
        for key, old, reason in conversion.translated_conf
    )
    assert any("[spark-config][ARM]" in line for line in conversion.shape_mapping_log_lines)


def test_non_arm_cluster_preserves_general_arrow_default():
    conversion, conf = _spark_conf("m5.xlarge")

    assert conversion.aidp_payload["workerConfig"]["workerShape"] != "arm.generic"
    assert conf[ARM_ARROW_CONFIG_KEY] == "true"


def test_non_arm_cluster_preserves_explicit_source_false():
    _, conf = _spark_conf("m5.xlarge", "false")

    assert conf[ARM_ARROW_CONFIG_KEY] == "false"
