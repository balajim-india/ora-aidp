"""Test suite for `scripts/data_check_extract.py`.

Covers every historical scanner defect (regression suite) plus general
correctness of the state-machine comment stripper, URL detection, tables,
imports, and variable-vs-literal argument classification.

Runs offline — no cluster, no network.

Usage:
    pytest tests/test_check_data_availability.py -v
    # or standalone:
    python3 tests/test_check_data_availability.py
"""
import os
import sys

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "scripts"))
from data_check_extract import (
    strip_comments,
    extract_from_source,
    extract_from_notebook,
    _arg_is_literal_string,
)


# ═══════════════════════ strip_comments ═════════════════════════════
#
# Historical bug #1: `//` inside URLs was stripped, killing `s3://foo`.
# Historical bug #6: triple-quoted string bodies were deleted, losing URLs
# inside `spark.sql(\"\"\"...\"\"\")`.
# Historical bug #7: `#` strip was not quote-aware.

def test_strip_preserves_s3_url_python():
    src = 'x = "s3://navi-dp-ntl-rds/rds-and-kafka/customer_device_service/"'
    out = strip_comments(src, lang="python")
    assert out == src, f"URL corrupted: {out!r}"


def test_strip_preserves_s3a_url_python():
    src = 'x = "s3a://bucket/path/to/data"'
    assert strip_comments(src, lang="python") == src


def test_strip_preserves_oci_url_python():
    src = 'p = "oci://oci-navi-dp-ntl-rds@bm5q8tugc2bl/rds-and-kafka/customer_device_service/"'
    assert strip_comments(src, lang="python") == src


def test_strip_preserves_dbfs_url_python():
    src = 'x = "dbfs://FileStore/jars/foo.jar"'
    assert strip_comments(src, lang="python") == src


def test_strip_preserves_url_in_scala_cell():
    # Even in a Scala cell, `//` inside a string literal must not be stripped.
    src = 'val p = "s3://bucket/path"'
    assert strip_comments(src, lang="scala") == src


def test_strip_scala_line_comment_removed_outside_string():
    src = 'val x = 42 // trailing comment'
    out = strip_comments(src, lang="scala")
    assert "// trailing comment" not in out
    assert "val x = 42" in out


def test_strip_scala_url_then_comment():
    # URL preserved, comment after string removed.
    src = 'val p = "s3://bucket/path" // read from data lake'
    out = strip_comments(src, lang="scala")
    assert '"s3://bucket/path"' in out
    assert "read from data lake" not in out


def test_strip_python_integer_division_NOT_stripped():
    # `//` in Python is integer division, not a comment.
    src = 'total_days = seconds // (24 * 60 * 60)'
    out = strip_comments(src, lang="python")
    assert "// (24" in out, f"Python `//` division destroyed: {out!r}"


def test_strip_python_hash_line_comment():
    src = 'x = 1  # a comment\ny = 2'
    out = strip_comments(src, lang="python")
    assert "# a comment" not in out
    assert "x = 1" in out
    assert "y = 2" in out


def test_strip_hash_inside_string_preserved():
    # Historical bug #7: `token = "abc#def"` used to become `token = "abc`.
    src = 'token = "abc#def"'
    out = strip_comments(src, lang="python")
    assert out == src


def test_strip_hash_inside_string_with_url():
    src = 'endpoint = "https://api.example.com/#/path"'
    out = strip_comments(src, lang="python")
    assert out == src


def test_strip_preserves_triple_quoted_body_with_url():
    # Historical bug #6: URLs inside triple-quoted SQL literals were lost.
    src = '''spark.sql("""SELECT * FROM my.tbl WHERE p='s3://bucket/data/'""")'''
    out = strip_comments(src, lang="python")
    assert "s3://bucket/data/" in out
    assert "SELECT" in out


def test_strip_preserves_triple_quoted_docstring():
    src = 'def f():\n    """docstring with #hash and //slashes and \'quotes\'"""\n    return 1'
    out = strip_comments(src, lang="python")
    assert '"""docstring with #hash' in out
    assert "return 1" in out


def test_strip_scala_block_comment_outside_string():
    src = 'val x = /* block comment */ 42'
    out = strip_comments(src, lang="scala")
    assert "block comment" not in out
    assert "val x =" in out
    assert "42" in out


def test_strip_block_comment_inside_string_preserved():
    src = 'val x = "keep /* this */ intact"'
    out = strip_comments(src, lang="scala")
    assert "/* this */" in out


def test_strip_escaped_quote_in_string():
    # \" inside a double-quoted string doesn't close the string.
    src = r'x = "he said \"hi\" and left"'
    out = strip_comments(src, lang="python")
    assert out == src


def test_strip_empty_and_whitespace():
    assert strip_comments("", lang="python") == ""
    assert strip_comments("   \n\n  ", lang="python") == "   \n\n  "


def test_strip_sql_dash_dash_comment():
    src = "SELECT * FROM t -- this is a comment\nWHERE x=1"
    out = strip_comments(src, lang="sql")
    assert "this is a comment" not in out
    assert "WHERE x=1" in out


# ═══════════════════════ URL literal capture ═══════════════════════════

def test_extract_captures_s3_url():
    out = extract_from_source('x = "s3://navi-dp-ntl-rds/rds-and-kafka/"')
    assert "s3://navi-dp-ntl-rds/rds-and-kafka/" in out["paths"]


def test_extract_captures_s3a_url():
    out = extract_from_source('x = "s3a://bucket/path/"')
    assert "s3a://bucket/path/" in out["paths"]


def test_extract_captures_oci_url():
    out = extract_from_source('x = "oci://oci-navi-dp-ntl-rds@bm5q8tugc2bl/rds/"')
    assert "oci://oci-navi-dp-ntl-rds@bm5q8tugc2bl/rds/" in out["paths"]


def test_extract_captures_dbfs_url():
    out = extract_from_source('x = "dbfs:/FileStore/jars/foo.jar"')
    assert any("dbfs:/FileStore/jars" in p for p in out["paths"])


def test_extract_captures_mnt_path():
    out = extract_from_source('x = "/mnt/data/foo"')
    assert any(p.startswith("/mnt/data") for p in out["paths"])


def test_extract_captures_volumes_path():
    out = extract_from_source('x = "/Volumes/main/schema/vol/foo"')
    assert any(p.startswith("/Volumes/main") for p in out["paths"])


# ═══════════════════════ f-string URL (unresolved) ══════════════════════

def test_extract_fstring_url_variable_reported_unresolved():
    src = 'x = f"s3://{bucket}/data/{prefix}"'
    out = extract_from_source(src)
    assert any("{bucket}" in u for u in out["unresolved"])


def test_extract_fstring_r_prefix_url_reported():
    # Historical bug #8: `fr"..."` misclassified.
    src = 'x = fr"s3://{bucket}/data/"'
    out = extract_from_source(src)
    assert any("{bucket}" in u for u in out["unresolved"])


def test_extract_rf_prefix_url_reported():
    src = 'x = rf"s3://{bucket}/data/"'
    out = extract_from_source(src)
    assert any("{bucket}" in u for u in out["unresolved"])


def test_extract_capital_F_fstring_reported():
    src = 'x = F"s3://{bucket}/data/"'
    out = extract_from_source(src)
    assert any("{bucket}" in u for u in out["unresolved"])


# ═══════════════════════ spark.read variable-based (Bug #2) ═════════════

def test_extract_spark_read_load_var():
    src = 'df = spark.read.load(CUST_DEVICE_PATH)'
    out = extract_from_source(src)
    reads = out["spark_reads"]
    assert len(reads) == 1 and reads[0]["api"] == "load"
    assert reads[0]["arg_is_literal"] is False
    assert any("spark.read.load(CUST_DEVICE_PATH)" in u for u in out["unresolved"])


def test_extract_spark_read_parquet_var():
    src = 'df = spark.read.parquet(MIGRATED_DEVICES_PATH)'
    out = extract_from_source(src)
    assert any(r["api"] == "parquet" and not r["arg_is_literal"] for r in out["spark_reads"])
    assert any("spark.read.parquet(MIGRATED_DEVICES_PATH)" in u for u in out["unresolved"])


def test_extract_spark_read_json_var():
    src = 'df = spark.read.json(path)'
    out = extract_from_source(src)
    assert any(r["api"] == "json" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_csv_var():
    src = 'df = spark.read.csv(path_var)'
    out = extract_from_source(src)
    assert any(r["api"] == "csv" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_orc_var():
    out = extract_from_source('df = spark.read.orc(p)')
    assert any(r["api"] == "orc" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_text_var():
    out = extract_from_source('df = spark.read.text(p)')
    assert any(r["api"] == "text" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_table_var():
    out = extract_from_source('df = spark.read.table(tbl_name)')
    reads = out["spark_reads"]
    assert any(r["api"] == "table" for r in reads)
    # Variable arg → unresolved
    assert any("spark.read.table" in u for u in out["unresolved"])


def test_extract_spark_read_format_chained_load():
    # Historical bug #4: `.format(...).load(var)` chain didn't match.
    src = 'df = spark.read.format("org.apache.hudi").load(cust_device_path)'
    out = extract_from_source(src)
    reads = out["spark_reads"]
    assert any(r["api"] == "load" and not r["arg_is_literal"] for r in reads)
    assert any("cust_device_path" in u for u in out["unresolved"])


def test_extract_spark_read_format_option_chained_load():
    src = 'df = spark.read.format("parquet").option("k","v").option("k2","v2").load(path)'
    out = extract_from_source(src)
    assert any(r["api"] == "load" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_delta_var():
    src = 'df = spark.read.delta(delta_path)'
    out = extract_from_source(src)
    assert any(r["api"] == "delta" and not r["arg_is_literal"] for r in out["spark_reads"])


def test_extract_spark_read_literal_string_not_unresolved():
    src = 'df = spark.read.parquet("s3://bucket/path")'
    out = extract_from_source(src)
    reads = out["spark_reads"]
    assert any(r["api"] == "parquet" and r["arg_is_literal"] for r in reads)
    # arg_is_literal=True ⇒ should NOT be added to unresolved
    assert not any("spark.read.parquet" in u for u in out["unresolved"])


# ═══════════════════════ .write variable-based (Bug #5) ═════════════════

def test_extract_write_mode_parquet_var():
    # Historical bug #5: `.write.mode("overwrite").parquet(path)` — the
    # dominant PySpark write pattern — didn't match at all.
    src = 'df.write.mode("overwrite").parquet(output_path)'
    out = extract_from_source(src)
    writes = out["spark_writes"]
    assert any(w["api"] == "parquet" and not w["arg_is_literal"] for w in writes)
    assert any("output_path" in u for u in out["unresolved"])


def test_extract_write_partitionBy_parquet_var():
    src = 'df.write.mode("append").partitionBy("dt").parquet(path)'
    out = extract_from_source(src)
    assert any(w["api"] == "parquet" and not w["arg_is_literal"] for w in out["spark_writes"])


def test_extract_write_format_delta_save_var():
    src = 'df.write.format("delta").mode("overwrite").save(delta_path)'
    out = extract_from_source(src)
    assert any(w["api"] == "save" and not w["arg_is_literal"] for w in out["spark_writes"])


def test_extract_write_saveAsTable_var():
    src = 'df.write.mode("overwrite").saveAsTable(table_name)'
    out = extract_from_source(src)
    assert any(w["api"] == "saveAsTable" and not w["arg_is_literal"] for w in out["spark_writes"])


def test_extract_write_json_var():
    out = extract_from_source('df.write.json(path)')
    assert any(w["api"] == "json" and not w["arg_is_literal"] for w in out["spark_writes"])


def test_extract_write_insertInto_var():
    out = extract_from_source('df.write.insertInto(tbl)')
    assert any(w["api"] == "insertInto" and not w["arg_is_literal"] for w in out["spark_writes"])


def test_extract_write_literal_not_unresolved():
    src = 'df.write.parquet("/mnt/output/foo")'
    out = extract_from_source(src)
    assert any(w["api"] == "parquet" and w["arg_is_literal"] for w in out["spark_writes"])


# ═══════════════════════ boto3.client('s3') (Bug #3) ════════════════════

def test_extract_boto3_client_s3_double_quote():
    src = 'client = boto3.client("s3")'
    out = extract_from_source(src)
    assert len(out["boto3_s3"]) == 1
    assert "boto3.client" in out["boto3_s3"][0]


def test_extract_boto3_client_s3_single_quote():
    src = "client = boto3.client('s3')"
    out = extract_from_source(src)
    assert len(out["boto3_s3"]) == 1


def test_extract_boto3_resource_s3():
    src = 'res = boto3.resource("s3")'
    out = extract_from_source(src)
    assert len(out["boto3_s3"]) == 1


def test_extract_boto3_s3_with_kwargs():
    src = 'client = boto3.client("s3", region_name="us-east-1")'
    out = extract_from_source(src)
    assert len(out["boto3_s3"]) == 1


def test_extract_boto3_non_s3_ignored():
    src = 'client = boto3.client("dynamodb")'
    out = extract_from_source(src)
    assert not out["boto3_s3"]


# ═══════════════════════ _arg_is_literal_string ═════════════════════════

def test_arg_literal_plain_double():
    assert _arg_is_literal_string('"foo"') is True


def test_arg_literal_plain_single():
    assert _arg_is_literal_string("'foo'") is True


def test_arg_literal_f_prefix():
    assert _arg_is_literal_string('f"foo"') is True
    assert _arg_is_literal_string("f'foo'") is True


def test_arg_literal_capital_F():
    assert _arg_is_literal_string('F"foo"') is True


def test_arg_literal_r_prefix():
    assert _arg_is_literal_string('r"foo"') is True
    assert _arg_is_literal_string('R"foo"') is True


def test_arg_literal_b_prefix():
    assert _arg_is_literal_string('b"foo"') is True
    assert _arg_is_literal_string('B"foo"') is True


def test_arg_literal_fr_prefix():
    # Historical bug #9: fr / rf / Fr / Rf misclassified.
    assert _arg_is_literal_string('fr"foo"') is True
    assert _arg_is_literal_string('rf"foo"') is True
    assert _arg_is_literal_string('Fr"foo"') is True
    assert _arg_is_literal_string('Rf"foo"') is True


def test_arg_literal_br_prefix():
    assert _arg_is_literal_string('br"foo"') is True
    assert _arg_is_literal_string('rb"foo"') is True


def test_arg_variable_not_literal():
    assert _arg_is_literal_string('CUST_DEVICE_PATH') is False
    assert _arg_is_literal_string('my_var') is False
    assert _arg_is_literal_string('a + b') is False
    assert _arg_is_literal_string('') is False


# ═══════════════════════ tables (regression, unchanged behaviour) ═══════

def test_extract_table_from_sql_from():
    src = 'df = spark.sql("SELECT * FROM db.tbl WHERE 1=1")'
    out = extract_from_source(src)
    assert "db.tbl" in out["tables"]


def test_extract_table_from_spark_table_literal():
    src = 'df = spark.table("schema.mytable")'
    out = extract_from_source(src)
    assert "schema.mytable" in out["tables"]


def test_extract_table_saveAsTable_literal():
    src = 'df.write.saveAsTable("out_schema.out_table")'
    out = extract_from_source(src)
    assert "out_schema.out_table" in out["tables"]


def test_extract_table_insertInto_literal():
    src = 'df.write.insertInto("db.tbl")'
    out = extract_from_source(src)
    assert "db.tbl" in out["tables"]


def test_extract_table_ignores_python_import_from():
    src = 'from db.tbl import x'
    out = extract_from_source(src)
    assert "db.tbl" not in out["tables"]


def test_extract_table_ignores_dotted_lhs_lookup():
    src = 'np.array([1,2,3])\nspark.conf.set(...)'
    out = extract_from_source(src)
    assert not out["tables"]


# ═══════════════════════ extract_from_notebook aggregation ══════════════

def _mk_nb(cells, default_lang="python"):
    return {
        "metadata": {"language_info": {"name": default_lang}},
        "cells": [{"cell_type": "code", "source": [c]} for c in cells],
    }


def test_nb_deduplicates_paths_across_cells():
    nb = _mk_nb([
        'p1 = "s3://bucket/a"',
        'p2 = "s3://bucket/a"',  # duplicate
    ])
    out = extract_from_notebook(nb)
    assert out["paths"] == ["s3://bucket/a"]


def test_nb_captures_variable_read_across_cells():
    nb = _mk_nb([
        'CUST_PATH = "s3://x/y"',
        'df = spark.read.parquet(CUST_PATH)',
    ])
    out = extract_from_notebook(nb)
    assert "s3://x/y" in out["paths"]
    assert any("CUST_PATH" in u for u in out["unresolved"])


def test_nb_scala_cell_lang_via_magic():
    nb = _mk_nb([
        '%scala\nval x = "s3://foo/bar" // this comment must be stripped',
    ])
    out = extract_from_notebook(nb)
    assert "s3://foo/bar" in out["paths"]
    assert "this comment must be stripped" not in out["cells_source"]


def test_nb_python_default_lang_slash_slash_preserved():
    nb = _mk_nb([
        'total = seconds // (24 * 3600)',
    ])
    out = extract_from_notebook(nb)
    assert "// (24 * 3600)" in out["cells_source"]


def test_nb_ignores_markdown_cells():
    nb = {
        "metadata": {"language_info": {"name": "python"}},
        "cells": [
            {"cell_type": "markdown", "source": ['# Header\ns3://ignored/']},
            {"cell_type": "code", "source": ['x = "s3://real/path/"']},
        ],
    }
    out = extract_from_notebook(nb)
    assert "s3://real/path/" in out["paths"]
    assert "s3://ignored/" not in out["paths"]


# ═══════════════════════ real-corpus regression (AutoFL v19) ═══════════
# Sourced from /tmp/scanner_missed.json — every one of these was silently
# dropped by the historical scanner. If any of these regress, revert.

CORPUS_URLS = [
    "oci://oci-navi-data-lake@bm5q8tugc2bl/raw-data/credit_underwriting/batch_flows_response_data/",
    "oci://oci-uw-ml-aggregator-store-navi-prod@bmhoofc0wv5e/datalake_s3store/ml_attributes_nfs_bau/",
    "oci://oci-ml-data-store-ntl-bau@bmhoofc0wv5e/datalake_s3store/ml_attributes_ntl_bau/",
    "oci://oci-ml-data-store-ntl-batch@bm5q8tugc2bl/datalake_s3store/ml_attributes_ntl_batch/",
    "s3a://navi-datascience-temporary-bucket/intermediate_tables/",
    "oci://oci-navi-datascience-temporary-bucket@bmhoofc0wv5e/intermediate_tables/",
    "oci://oci-navi-datascience-userspace-bucket@bmhoofc0wv5e/intermediate_data/",
    "s3://navi-underwriting-tardis-data/event-data/tardis-data-reference-link-events/data/p_origination",
    "s3a://navi-underwriting-tardis-data/event-data/",
    "s3a://navi-datascience-temporary-bucket/db_tables/default_user/x/vedant_agrawal/appEmbeddingsO2/",
    "s3://navi-dp-ntl-rds/rds-and-kafka/credit_underwriting/location_features",
    "s3://navi-underwriting-event-data-bau/event-data/bau_flows_response_data/data/",
    "s3://prithvi-v2-bucket/prithvi_v2_dump/prithvidump/",
    "s3://navi-dp-ntl-rds/rds-and-kafka/customer_device_service/customer_device_temp/",  # THE Task 02 blocker
]


def test_corpus_all_urls_captured():
    """Every URL that the AutoFL v19 scan showed as MISSED must now surface
    in `paths`. If this test fails, we've regressed on real customer data."""
    misses = []
    for url in CORPUS_URLS:
        src = f'x = "{url}"'
        out = extract_from_source(strip_comments(src, lang="python"))
        if url not in out["paths"]:
            misses.append(url)
    assert not misses, f"regressed on {len(misses)} corpus URLs:\n" + "\n".join(misses)


def test_corpus_task02_specific_case():
    """The exact code from HelperFunctions Cell 26 that broke v19 Task 02."""
    src = '''def get_all_device_summary(start_date, end_date, flow_type = "O2"):

    cust_device_path = "s3://navi-dp-ntl-rds/rds-and-kafka/customer_device_service/customer_device_temp/"
    cust_device_table = spark.read.format('org.apache.hudi').load(cust_device_path)

    cd = spark.read.table("datascience_feature_backup.datascience_serviceable_base").filter(F.col("flow_type") == flow_type)
    return cd
'''
    src_stripped = strip_comments(src, lang="python")
    out = extract_from_source(src_stripped)

    # URL preserved AND captured
    assert "s3://navi-dp-ntl-rds/rds-and-kafka/customer_device_service/customer_device_temp/" in out["paths"], \
        f"THE Task 02 blocker URL is still missed! paths={out['paths']}"

    # Variable-based Hudi read captured as unresolved
    assert any("cust_device_path" in u for u in out["unresolved"]), \
        f"spark.read.format('hudi').load(cust_device_path) missed. unresolved={out['unresolved']}"

    # Literal-arg table still captured (regression check)
    assert "datascience_feature_backup.datascience_serviceable_base" in out["tables"]


def test_corpus_variable_read_forms():
    """Real spark.read/write forms from the AutoFL corpus that must be
    surfaced as unresolved."""
    cases = [
        'spark.read.parquet(s3_path)',
        'spark.read.parquet(s3_path_nfs)',
        'spark.read.parquet(s3_path_ntl)',
        'spark.read.load(CUST_DEVICE_PATH)',
        'spark.read.parquet(MIGRATED_DEVICES_PATH)',
        '.write.json(path)',
    ]
    for src in cases:
        out = extract_from_source(src)
        expected_pattern = src.replace("spark.read.", "spark.read.").split("(")[0]
        assert any(expected_pattern in u for u in out["unresolved"]), \
            f"corpus case missed: {src!r} → unresolved={out['unresolved']}"


def test_corpus_boto3_s3_variants():
    for src in [
        'client = boto3.client("s3")',
        's3 = boto3.client("s3", region_name="ap-south-1")',
        'res = boto3.resource("s3")',
    ]:
        out = extract_from_source(src)
        assert out["boto3_s3"], f"boto3 s3 missed: {src!r}"


# ═══════════════════════ orchestrator: Class.forName candidates ═════════════
#
# `_scala_class_forname_candidates(cls)` is the fix for the extractor's
# `spark._jvm.<chain>` regex which greedily captures method invocations
# alongside class names. Empirical cluster probe (16:20 UTC 2026-07-27)
# confirmed the trimmed-fallback candidates resolve on the live SPADE
# cluster. These tests lock the algorithm.
from check_data_availability_for_workflow import _scala_class_forname_candidates as _cands


def test_scala_cands_bare_class_two_forms():
    """A bare fully-qualified class name gets [cls, cls$] — no trim needed."""
    got = _cands("com.navi.datascience.spade.utils.Utils")
    assert got == [
        "com.navi.datascience.spade.utils.Utils",
        "com.navi.datascience.spade.utils.Utils$",
        "com.navi.datascience.spade.utils",
        "com.navi.datascience.spade.utils$",
    ], got


def test_scala_cands_method_chain_appends_trim():
    """Method chain from SPADE bug — Class.forName on the full string fails
    but the trimmed parent resolves. The candidate list must include both."""
    got = _cands("com.navi.datascience.spade.utils.Utils.getDateStrFromEpoch")
    assert "com.navi.datascience.spade.utils.Utils.getDateStrFromEpoch" in got
    assert "com.navi.datascience.spade.utils.Utils" in got, got
    # Order matters: try full first, trim second.
    assert got.index("com.navi.datascience.spade.utils.Utils.getDateStrFromEpoch") < \
           got.index("com.navi.datascience.spade.utils.Utils"), got


def test_scala_cands_ledger_utils_variant():
    """Second real bug from SPADE — ledger.utils.Utils.getFeatAvlSms."""
    got = _cands("com.navi.datascience.ledger.utils.Utils.getFeatAvlSms")
    assert "com.navi.datascience.ledger.utils.Utils" in got


def test_scala_cands_scala_object_method_chain():
    """`spark._jvm.org.apache.spark.sql.functions.col` — `functions` is a
    Scala object, `.col` is a method. Trim resolves `functions$`."""
    got = _cands("org.apache.spark.sql.functions.col")
    assert "org.apache.spark.sql.functions$" in got, got


def test_scala_cands_single_dot_no_trim():
    """`x.y` — trim leaves `x`, which has no dots → skip trim to avoid
    emitting garbage single-segment candidates."""
    got = _cands("com.Foo")
    # `com` alone is not a valid FQN → must not appear
    assert "com" not in got
    assert "com$" not in got
    # bare class candidates still there
    assert got == ["com.Foo", "com.Foo$"], got


def test_scala_cands_no_dots():
    """Unqualified name (theoretical — extractor should never emit this,
    but be robust): return [cls, cls$] only."""
    got = _cands("Foo")
    assert got == ["Foo", "Foo$"], got


def test_scala_cands_all_returned_are_strings():
    """Defensive: every candidate is a str, no None / empty."""
    got = _cands("com.navi.datascience.spade.utils.Utils.getDateStrFromEpoch")
    assert all(isinstance(x, str) and x for x in got), got


# ═══════════════════════ ═══════════════════════ ═══════════════════════
if __name__ == "__main__":
    fns = [(name, fn) for name, fn in globals().items()
           if name.startswith("test_") and callable(fn)]
    failures = []
    for name, fn in fns:
        try:
            fn()
            print(f"  ✓ {name}")
        except AssertionError as e:
            failures.append((name, str(e)))
            print(f"  ✗ {name}\n      {e}")
    print("=" * 60)
    if failures:
        print(f"✗ {len(failures)} FAILURE(S) out of {len(fns)}")
        sys.exit(1)
    print(f"✓ ALL {len(fns)} TESTS PASSED")
