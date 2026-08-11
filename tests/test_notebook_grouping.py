"""Regression tests for cell-preserving grouped notebook staging."""
from pathlib import Path
import sys

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))

from notebook_grouping import attach_group_metadata, build_groups
from job_migrate import _lifecycle_paths


def _cell(source, cell_type="code"):
    return {"cell_type": cell_type, "source": [source]}


def test_adjacent_safe_python_cells_share_a_conversion_group():
    cells = [_cell("import os\n"), _cell("x = 1\n"), _cell("%sql\nselect 1\n")]
    plans = [{"action": "execute"}, {"action": "execute"}, {"action": "execute"}]
    groups = build_groups(cells, plans)
    assert groups[0]["cells"] == [0, 1]
    assert groups[0]["language"] == "python"
    assert groups[1]["cells"] == [2]
    assert groups[1]["language"] == "sql"


def test_write_and_magic_cells_are_group_boundaries():
    cells = [_cell("x = 1\n"), _cell("df.write.parquet('oci://x')\n"), _cell("%run ./utils\n")]
    plans = [{"action": "execute"}, {"action": "write"}, {"action": "execute"}]
    groups = build_groups(cells, plans)
    assert [group["cells"] for group in groups] == [[0]]


def test_streaming_write_cell_is_a_group_boundary():
    cells = [
        _cell("prepared = spark.read.json('oci://source')\n"),
        _cell("prepared.writeStream.format('delta').toTable('catalog.events')\n"),
        _cell("after_stream = spark.table('catalog.events')\n"),
    ]
    groups = build_groups(cells, [{"action": "execute"}] * len(cells))
    assert [group["cells"] for group in groups] == [[0], [2]]


def test_metadata_does_not_change_cell_order_or_cell_count():
    notebook = {"cells": [_cell("x = 1\n"), _cell("# heading\n", "markdown")]}
    groups = build_groups(notebook["cells"], [{"action": "execute"}, {"action": "skip_markdown"}])
    attach_group_metadata(notebook, groups, "/Workspace/a.ipynb", "abc")
    assert len(notebook["cells"]) == 2
    assert notebook["metadata"]["aidp_migration"]["cell_order"] == [0, 1]


def test_lifecycle_paths_keep_source_and_versioned_siblings_together():
    source, inpro, backup_stem = _lifecycle_paths("Users/demo/Example.ipynb")
    assert source == "/Workspace/Users/demo/Example.ipynb"
    assert inpro == "/Workspace/Users/demo/Example_inpro.ipynb"
    assert backup_stem.format(7) == "/Workspace/Users/demo/Example_bkpv7.ipynb"
