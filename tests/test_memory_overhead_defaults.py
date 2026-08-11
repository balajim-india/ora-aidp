from dbx_export.cluster_converter import RECOMMENDED_SPARK_CONFIG, convert_dbx_cluster


def _conf(spec):
    payload = convert_dbx_cluster(spec, "test", prefix="ai_tool").aidp_payload
    return payload["clusterRuntimeConfig"]["sparkAdvancedConfigurations"]


def test_default_memory_overhead_is_ten_percent():
    conf = _conf({"node_type_id": "g4dn.4xlarge"})
    assert conf["spark.executor.memoryOverheadFactor"] == "0.1"
    assert conf["spark.driver.memoryOverheadFactor"] == "0.1"
    assert RECOMMENDED_SPARK_CONFIG["spark.executor.memoryOverheadFactor"] == "0.1"


def test_explicit_source_memory_overhead_still_wins():
    conf = _conf({
        "node_type_id": "g4dn.4xlarge",
        "spark_conf": {
            "spark.executor.memoryOverheadFactor": "0.15",
            "spark.driver.memoryOverheadFactor": "0.12",
        },
    })
    assert conf["spark.executor.memoryOverheadFactor"] == "0.15"
    assert conf["spark.driver.memoryOverheadFactor"] == "0.12"
