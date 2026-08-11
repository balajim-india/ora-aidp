"""Regression tests for latent boto3/S3 code in %run child notebooks."""

import ast
import os
import re
import types

import pytest


REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SOURCE = os.path.join(REPO, "scripts", "job_migrate.py")


def _load_rewriters():
    """Load only the pure helpers under test, avoiding runtime-only deps."""
    with open(SOURCE, encoding="utf-8") as handle:
        tree = ast.parse(handle.read())

    wanted_functions = {
        "_apply_s3_translations",
        "_comment_out_top_level_aws_imports",
        "_rewrite_read_data_from_s3_wrapper",
        "_cell_is_python",
    }
    wanted_names = {"_DEFAULT_TENANCY_NS", "_TOP_LEVEL_AWS_IMPORT_RE"}
    kept = []
    for node in tree.body:
        if isinstance(node, ast.FunctionDef) and node.name in wanted_functions:
            kept.append(node)
        elif isinstance(node, ast.Assign):
            if any(
                isinstance(target, ast.Name) and target.id in wanted_names
                for target in node.targets
            ):
                kept.append(node)

    module = types.ModuleType("job_migrate_s3_partial")
    module.re = re
    module._ns_for_oci_bucket = lambda _bucket: None
    exec(compile(ast.Module(body=kept, type_ignores=[]), SOURCE, "exec"), module.__dict__)
    return module


@pytest.fixture(scope="module")
def jm():
    return _load_rewriters()


LEGACY_READER = '''def read_data_from_s3(bucket_name, prefix, source_name, file_format="json"):
    s3_client = boto3.client('s3')
    s3_key = f"{prefix}/{source_name}.json".lstrip("/")
    response = s3_client.get_object(Bucket=bucket_name, Key=s3_key)
    file_content = response['Body'].read().decode('utf-8')
    if file_format == "json":
        return json.loads(file_content)
    raise ValueError(file_format)
'''


def test_canonical_reader_uses_aidp_compat(jm):
    out = jm._rewrite_read_data_from_s3_wrapper(LEGACY_READER)

    assert "from aidp_compat import read_s3_object" in out
    assert "read_s3_object(bucket_name, object_key)" in out
    assert "boto3" not in out
    assert ".get_object(" not in out
    assert "raise" in out


def test_canonical_reader_rewrite_is_idempotent(jm):
    once = jm._rewrite_read_data_from_s3_wrapper(LEGACY_READER)
    assert jm._rewrite_read_data_from_s3_wrapper(once) == once


def test_unrecognized_wrapper_is_not_replaced(jm):
    src = LEGACY_READER.replace("read_data_from_s3", "custom_reader")
    assert jm._rewrite_read_data_from_s3_wrapper(src) == src


def test_top_level_aws_imports_are_disabled(jm):
    src = "import boto3\nfrom botocore.exceptions import NoCredentialsError\nimport json"
    out = jm._comment_out_top_level_aws_imports(src)

    active = "\n".join(
        line for line in out.splitlines() if not line.lstrip().startswith("#")
    )
    assert "import boto3" not in active
    assert "from botocore" not in active
    assert "import json" in active
    assert jm._comment_out_top_level_aws_imports(out) == out


def test_wrapper_and_dynamic_s3_path_transforms_compose(jm):
    src = LEGACY_READER + '''\npath = f"s3://{bucket}/{prefix}/table_v{version}/partitioned_data/"\n'''
    out = jm._rewrite_read_data_from_s3_wrapper(src)
    out = jm._comment_out_top_level_aws_imports(out)
    out = jm._apply_s3_translations(out)

    assert "read_s3_object" in out
    assert "s3://" not in out
    assert 'f"oci://oci-{bucket}@bmhoofc0wv5e/' in out


def test_shared_parent_child_helper_invokes_all_s3_rewriters():
    tree = ast.parse(open(SOURCE, encoding="utf-8").read())
    helper = next(
        node for node in tree.body
        if isinstance(node, ast.FunctionDef) and node.name == "_apply_field_learned_swaps"
    )
    calls = {
        node.func.id
        for node in ast.walk(helper)
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Name)
    }
    assert {
        "_rewrite_read_data_from_s3_wrapper",
        "_comment_out_top_level_aws_imports",
        "_apply_s3_translations",
    } <= calls
