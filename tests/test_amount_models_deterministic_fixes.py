"""Regression coverage for deterministic Amount Models fresh-conversion fixes."""

from __future__ import annotations

import ast
import os
import sys

import pytest


sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))


@pytest.fixture(scope="module")
def jm():
    import job_migrate

    return job_migrate


@pytest.mark.parametrize(
    "src",
    [
        'ds_proxy_dump = spark.table("dsproxy.complete_meta_dump")',
        '''seg1_model_live_date = "2026-05-02"
seg2_model_live_date = "2026-05-02"
repeat_model_live_date = "2026-05-02"
topup_model_live_date = "2026-05-02"''',
        """seg1_dates = []
for diff in range(len(seg1_unique_dates)-1, -1, -1):
    date = str((curr_timestamp-timedelta(days=diff)).date())
    seg1_dates.append(date)""",
        """seg1_psi_calc, _ = CSI_calc(
    oot,
    seg1_live_flow_data2[
        seg1_live_flow_data2.date.astype(str) == curr_date
    ][seg1_features],
    10,
    seg1_features,
)""",
    ],
)
def test_shared_pipeline_preserves_business_data_selection(jm, src):
    assert jm._apply_field_learned_swaps(src) == src


LEGACY_CSI = '''def CSI_calc(data1, data2, dec_sm, model_cols_input):
    csi_mod_vs_oot = pd.DataFrame()
    var_issues = []
    for var in model_cols_input:
        try:
            temp = data1[[var]]
            temp_oot = data2[[var]]
            temp['decile'] = pd.qcut(temp[var], dec_sm, duplicates='drop')
            t1 = pd.DataFrame(temp['decile'].value_counts()).reset_index()
            t1 = t1.rename(columns={'index': 'bins', 'decile': 'count_oot1'})
            t1_oot = pd.DataFrame(temp_oot['decile'].value_counts()).reset_index()
            t1_oot = t1_oot.rename(columns={'index': 'bins', 'decile': 'count_oot2'})
            t1_all = t1.merge(t1_oot, on='bins', how='outer')
            t1_all['csi_decile'] = 0
            csi_mod_vs_oot = csi_mod_vs_oot.append(t1_all)
        except:
            var_issues.append(var)
    return csi_mod_vs_oot, var_issues'''


def test_legacy_csi_is_replaced_with_pandas2_safe_function(jm):
    out = jm._rewrite_pandas2_csi_calc(LEGACY_CSI)
    ast.parse(out)
    assert "pd.concat([temp_0, temp_non0])" in out
    assert "t1.columns = ['bins', 'count_oot1']" in out
    assert "t1_oot.columns = ['bins', 'count_oot2']" in out
    assert "t1_all.loc[both, 'log']" in out
    assert "ignore_index=True" in out
    assert ".append(t1_all)" not in out
    assert jm._rewrite_pandas2_csi_calc(out) == out


def test_csi_rule_requires_exact_function_signature(jm):
    src = LEGACY_CSI.replace(
        "def CSI_calc(data1, data2, dec_sm, model_cols_input):",
        "def other_calc(data1, data2, dec_sm, model_cols_input):",
    )
    assert jm._rewrite_pandas2_csi_calc(src) == src


def test_shared_pipeline_applies_only_csi_compatibility(jm):
    out = jm._apply_field_learned_swaps(LEGACY_CSI)
    assert "t1.columns = ['bins', 'count_oot1']" in out
    assert ".append(t1_all)" not in out
    assert jm._apply_field_learned_swaps(out) == out
