# Pending notebook lifecycle feature

This folder is a portable holding area for the staged notebook feature. It is
not wired into the active branch.

Contents:

- `scripts/job_migrate.feature.py`: the feature-enabled `job_migrate.py`
  snapshot. Use it only to derive/apply the focused lifecycle diff against the
  target repository; do not overwrite a newer target file wholesale.
- `scripts/notebook_grouping.py`: conservative, cell-preserving grouping logic.
- `tests/test_notebook_grouping.py`: focused regression tests.

The feature adds `--notebook-lifecycle output|staged|replace-source`.
`staged` creates `<name>_bkpvN.ipynb` and `<name>_inpro.ipynb`; replacement is
allowed only after a verified PASS and a source-fingerprint conflict check.
