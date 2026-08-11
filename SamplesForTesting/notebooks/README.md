# Databricks-to-AIDP notebook fixtures

Run `../generate_notebook_fixtures.py` from the `testing` directory to recreate these unexecuted fixtures. They are source inputs for migration testing, so do not run them in a standard local Python kernel.

`job_manifest.json` defines the seven numbered notebooks as the `NotebookLifecycleFixtureSuite` migration job. It intentionally has no cluster ID: supply your non-production AIDP cluster using `--cluster`.

| Notebook | Primary coverage |
| --- | --- |
| `01_python_context_and_write.ipynb` | **60 cells**: ten Python groups separated by writes, SQL, Scala, magics, and notebook calls |
| `02_mixed_python_sql_scala.ipynb` | **61 cells**: ten Python groups with alternating SQL/Scala handoffs |
| `03_widgets_task_values_and_dependencies.ipynb` | `%run`, widgets, task values, `notebook.run`, and `notebook.exit` |
| `04_storage_tables_streaming.ipynb` | **50 cells**: eight main Python groups plus a post-write readback group, with S3/S3A redirects, streaming checkpoints, and SQL boundaries |
| `05_magic_and_side_effect_boundaries.ipynb` | `%pip`, `%sh`, `%fs`, HTTP side effect, notebook call |
| `06_native_scala_etl.ipynb` | Native Scala detection and bare-cell language preservation |
| `07_native_sql_ddl_dml.ipynb` | Native SQL detection, DDL location, MERGE, and readback |
| `shared_common.ipynb`, `child_transform.ipynb` | Dependencies referenced by the workflow fixtures |

Suggested workflow tests:

1. Upload the full `testing/notebooks` folder so relative `%run` and `notebook.run` references resolve.
2. Use `job_manifest.json` to create/run the suite. Fixture `03` deliberately reads a task value from `extract`; add a preceding `extract` task that sets `row_count`, or run it as a conversion-only test.
3. Run conversion with `--notebook-lifecycle staged` first. Confirm every generated `_inpro.ipynb` has the same cell count/order and the `aidp_migration.groups` metadata.
4. After execution validation passes, rerun the selected fixture with `--notebook-lifecycle replace-source` and verify a new `_bkpvN.ipynb` was retained.

The fixtures intentionally use synthetic bucket names, table names, parameters, and a non-routable audit endpoint. Configure your test bucket mapping and supply real values before execution.
