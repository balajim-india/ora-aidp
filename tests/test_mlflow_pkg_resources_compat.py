from scripts import cluster_lifecycle as lifecycle


def test_pkg_resources_maps_to_compatible_setuptools():
    assert lifecycle._IMPORT_TO_PIP["pkg_resources"] == "setuptools==80.10.2"


def test_broken_mlflow_adds_compatible_setuptools_pin():
    packages = lifecycle._add_import_compat_requirements(["mlflow"], ["mlflow"])
    assert packages == ["mlflow", "setuptools==80.10.2"]


def test_mlflow_compat_pin_is_deduplicated():
    packages = lifecycle._add_import_compat_requirements(
        ["mlflow", "setuptools==80.10.2"], ["mlflow"]
    )
    assert packages == ["mlflow", "setuptools==80.10.2"]


def test_pkg_resources_is_not_a_standalone_requirement(monkeypatch):
    monkeypatch.setattr(lifecycle, "_pypi_reachable", lambda: False)
    lifecycle._pypi_cache.clear()
    assert lifecycle._resolve_pip_name("pkg_resources") == "setuptools==80.10.2"
