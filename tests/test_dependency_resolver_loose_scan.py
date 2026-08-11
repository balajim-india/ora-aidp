from dbx_export.dependency_resolver import (
    DependencyResolver,
    Graph,
    extract_run_targets,
)


def _notebook(source: str) -> dict:
    return {"cells": [{"cell_type": "code", "source": [source]}]}


def test_loose_scan_ignores_image_paths_and_workspace_user_roots():
    notebook = _notebook(
        """
plot_path = "/Workspace/Users/user@example.com/Monitoring/report.png"
workspace_root = "/Workspace/Users/user@example.com"
"""
    )

    inferred = set()
    targets = extract_run_targets(
        notebook,
        "/Users/user@example.com/Monitoring/main",
        inferred_out=inferred,
    )

    assert targets == []
    assert inferred == set()


def test_loose_scan_ignores_workspace_data_path_without_dynamic_run():
    notebook = _notebook(
        'model_scaling_files_path = '
        '"/Workspace/Users/u/BSRISK/DL V2/artifacts"'
    )

    inferred = set()
    targets = extract_run_targets(
        notebook,
        "/Users/u/BSRISK/Scoring_Job/bsrisk_scoring",
        inferred_out=inferred,
    )

    assert targets == []
    assert inferred == set()


def test_loose_scan_marks_indirect_candidate_as_inferred():
    notebook = _notebook(
        """
work_items = [("model", "./prepare", "./score")]
def run_child(path):
    dbutils.notebook.run(path, 0)
"""
    )

    inferred = set()
    targets = extract_run_targets(
        notebook,
        "/Users/user@example.com/Monitoring/main",
        inferred_out=inferred,
    )

    assert targets == [
        "/Users/user@example.com/Monitoring/prepare",
        "/Users/user@example.com/Monitoring/score",
    ]
    assert inferred == set(targets)


def test_direct_reference_upgrades_same_loose_candidate_to_required():
    notebook = _notebook(
        """
candidate = "./prepare"
dbutils.notebook.run("./prepare", 0)
"""
    )

    inferred = set()
    targets = extract_run_targets(
        notebook,
        "/Users/user@example.com/Monitoring/main",
        inferred_out=inferred,
    )

    assert targets == ["/Users/user@example.com/Monitoring/prepare"]
    assert inferred == set()


def test_direct_discovery_upgrades_existing_heuristic_node_to_required():
    graph = Graph()
    resolver = object.__new__(DependencyResolver)

    resolver._enqueue_notebook(
        graph,
        "/Users/user@example.com/Monitoring/prepare",
        role="run_dep",
        ref="heuristic-parent",
        strict_required=False,
    )
    assert graph.notebooks[
        "/Users/user@example.com/Monitoring/prepare"
    ].strict_required is False

    resolver._enqueue_notebook(
        graph,
        "/Users/user@example.com/Monitoring/prepare",
        role="run_dep",
        ref="direct-parent",
        strict_required=True,
    )
    assert graph.notebooks[
        "/Users/user@example.com/Monitoring/prepare"
    ].strict_required is True
