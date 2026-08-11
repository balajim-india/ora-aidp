from scripts.prepare_validation_cluster import (
    DEFAULT_COMPAT_LIBRARIES,
    failed_libraries,
    queued_jars,
    summarize_libraries,
)


def test_mlflow_setuptools_compat_wheel_is_a_default_cluster_library():
    assert DEFAULT_COMPAT_LIBRARIES == (
        "/Workspace/migration-dependencies/wheels/setuptools-80.10.2-py3-none-any.whl",
    )


def test_library_classification():
    items = [
        {"path": "/x/a.jar", "status": "INSTALL_ON_RESTART"},
        {"path": "/x/b.whl", "status": "INSTALLED"},
        {"path": "/x/c.txt", "status": "FAILED"},
    ]
    assert queued_jars(items) == ["/x/a.jar"]
    assert failed_libraries(items) == [items[2]]
    assert summarize_libraries(items)["/x/b.whl"] == "INSTALLED"
