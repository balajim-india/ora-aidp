"""Regression: the widgets.get -> compound-read rewrite must emit a 2-arg
oidlUtils.parameters.getParameter(name, default).

AIDP's JVM getParameter requires TWO args; a 1-arg getParameter("name") raises
`Py4JException: Method getParameter([String]) does not exist` at job-run time
(observed on the LPP config_url cell, 2026-07-23). Guards both the deterministic
emitter in _preprocess_cell_source and the prompt guidance.

Run: python -m pytest tests/test_getparameter_2arg.py -v
"""
import os
import re
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))


@pytest.fixture(scope="module")
def jm():
    import job_migrate
    return job_migrate


# bare 1-arg getParameter("x") — the crashing form (arg not followed by a comma)
_ONE_ARG = re.compile(r'getParameter\(\s*(["\'][^"\']+["\']|\w+)\s*\)')


class TestDeterministicEmitter:
    def test_widget_rewrite_is_two_arg(self, jm):
        out = jm._preprocess_cell_source('config_url = dbutils.widgets.get("config_url")')
        assert "get_parameters().get(" in out          # compound read present
        assert 'getParameter("config_url", "")' in out  # 2-arg form
        assert not _ONE_ARG.search(out), f"1-arg getParameter leaked: {out!r}"
        # `or None` wrapper MUST be present: absent param must collapse to None
        # (visible downstream crash), NOT silently default to "". Guards against a
        # regression to a bare `getParameter(k, "")` (the PR #33 form).
        assert '"") or None)' in out, f"missing 'or None' wrapper: {out!r}"

    def test_variable_arg_widget(self, jm):
        out = jm._preprocess_cell_source('x = dbutils.widgets.get(key_var)')
        assert "getParameter(key_var, \"\")" in out
        assert "or None)" in out          # same: absent -> None, not silent ""
        assert not _ONE_ARG.search(out)


class TestTaskValuesGetSentinel:
    """taskValues.get → getParameter: the Databricks `debugValue` is debug-only
    and must NOT become the runtime default (it would silently mask a missing
    cross-task value). A real `default` is kept; otherwise the sentinel
    `__PARAM_NOT_SET__` is emitted. Always 2-arg (AIDP requirement)."""

    def test_debugvalue_replaced_with_sentinel(self, jm):
        src = ('x = dbutils.jobs.taskValues.get(taskKey="FL_table_scoring", '
               'key="fl_score_table", debugValue="test1")')
        out = jm._rewrite_dbutils_api_renames(src)
        assert out.strip() == ('x = oidlUtils.parameters.getParameter('
                               '"fl_score_table", "__PARAM_NOT_SET__")')
        assert "test1" not in out            # debugValue must not survive

    def test_real_default_is_kept(self, jm):
        src = 'y = dbutils.jobs.taskValues.get(taskKey="A", key="k", default="real")'
        out = jm._rewrite_dbutils_api_renames(src)
        assert out.strip() == 'y = oidlUtils.parameters.getParameter("k", "real")'

    def test_no_default_gets_sentinel_not_one_arg(self, jm):
        # Regression: previously emitted a bare 1-arg getParameter("only_key"),
        # which raises Py4JException on AIDP. Must be 2-arg with the sentinel.
        src = 'z = dbutils.jobs.taskValues.get(taskKey="A", key="only_key")'
        out = jm._rewrite_dbutils_api_renames(src)
        assert out.strip() == ('z = oidlUtils.parameters.getParameter('
                               '"only_key", "__PARAM_NOT_SET__")')
        assert not _ONE_ARG.search(out)      # no crashing 1-arg form


class TestPromptsTwoArg:
    def test_cell_migrate_prompt_no_one_arg_compound(self, jm):
        # the compound-read example in the prompt must be 2-arg
        assert 'getParameter("name", "")' in jm.CELL_MIGRATE_PROMPT

    def test_fix_prompt_no_one_arg_compound(self):
        import agent_migrate
        assert 'getParameter("name", "")' in agent_migrate.FIX_PROMPT or \
               'getParameter("name", "")' in agent_migrate.MIGRATION_PROMPT
