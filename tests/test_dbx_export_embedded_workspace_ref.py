from dbx_export.sanitizer import rewrite_embedded_workspace_ref


def test_rewrites_second_users_root_from_already_rooted_path():
    malformed = (
        "/Users/kartikeya.agarwal@navi.com/"
        "Users/suvrat.jain@navi.com/ReadTributeRequestLogsBAUandBatch"
    )
    assert rewrite_embedded_workspace_ref(malformed) == (
        "/Users/suvrat.jain@navi.com/ReadTributeRequestLogsBAUandBatch"
    )


def test_rewrites_repeated_roots_after_export_prefix():
    malformed = (
        "/Workspace/testing/TEST_SUBHADIP/AI_MIGRATION/migration_folder/"
        "dbx_export/notebooks/Users/kartikeya.agarwal@navi.com/"
        "Users/suvrat.jain@navi.com/ReadTributeRequestLogsBAUandBatch.ipynb"
    )
    assert rewrite_embedded_workspace_ref(malformed) == (
        "/Users/suvrat.jain@navi.com/"
        "ReadTributeRequestLogsBAUandBatch.ipynb"
    )


def test_rewrites_embedded_root_from_non_workspace_prefix():
    assert rewrite_embedded_workspace_ref(
        "/Repos/team/project/helpers/Shared/common/Utility"
    ) == "/Shared/common/Utility"


def test_keeps_valid_single_workspace_root_unchanged():
    valid = "/Users/suvrat.jain@navi.com/ReadTributeRequestLogsBAUandBatch"
    assert rewrite_embedded_workspace_ref(valid) == valid
