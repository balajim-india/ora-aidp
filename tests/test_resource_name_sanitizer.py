from dbx_export.sanitizer import sanitize_cluster_name, sanitize_workflow_name


def test_workflow_name_removes_aidp_forbidden_brackets():
    assert sanitize_workflow_name(
        "[Collections_Orchestration]_State_Based_Allocation_Workflow",
        "ai_tool",
    ) == "ai_tool_Collections_Orchestration_State_Based_Allocation_Workflow"


def test_resource_names_keep_only_aidp_allowed_characters():
    assert sanitize_workflow_name("A.job [v2]/daily", "ai_tool") == (
        "ai_tool_A_job_v2/daily"
    )
    assert sanitize_cluster_name("orchestrator-state based (ARM)", "ai_tool") == (
        "ai_tool_orchestrator_state_based_ARM"
    )


def test_already_prefixed_resource_name_is_not_double_prefixed():
    assert sanitize_workflow_name("ai_tool_valid/name", "ai_tool") == (
        "ai_tool_valid/name"
    )
