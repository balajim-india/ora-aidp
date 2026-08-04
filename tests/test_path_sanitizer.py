"""Regression coverage for Databricks names that AI-DP does not accept."""

from dbx_export.sanitizer import (
    KIND_CONFIG,
    KIND_NOTEBOOK,
    dbx_to_aidp_path,
    sanitize_path,
    sanitize_segment,
    sanitize_task_key,
)


def test_plus_is_converted_to_underscore_in_segment_and_path():
    assert sanitize_segment("Utils_BS+SMS") == "Utils_BS_SMS"
    assert sanitize_path("Users/owner/BS+SMS/Utils_BS+SMS") == (
        "Users/owner/BS_SMS/Utils_BS_SMS"
    )


def test_notebook_destination_converts_plus_to_underscore():
    assert dbx_to_aidp_path(
        "/Users/vedant.agrawal@navi.com/Utils_BS+SMS",
        "/Workspace/ai_tool_exported",
        KIND_NOTEBOOK,
    ) == (
        "/Workspace/ai_tool_exported/notebooks/Users/"
        "vedant.agrawal@navi.com/Utils_BS_SMS.ipynb"
    )


def test_flat_file_destination_and_task_key_convert_plus():
    assert dbx_to_aidp_path(
        "/Users/owner/config+prod.yaml",
        "/Workspace/ai_tool_exported",
        KIND_CONFIG,
    ) == "/Workspace/ai_tool_exported/configs/config_prod.yaml"
    assert sanitize_task_key("Extract+Score") == "Extract_Score"


def test_repeated_replacement_characters_collapse():
    assert sanitize_segment("BS + SMS") == "BS_SMS"
