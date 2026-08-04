"""Offline regression tests for deterministic cluster-library discovery."""

import os
import sys


REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPTS = os.path.join(REPO, "scripts")
if SCRIPTS not in sys.path:
    sys.path.insert(0, SCRIPTS)

from fuse_scanner import extract_imports  # noqa: E402


def test_nested_imports_are_detected():
    source = '''def import_libraries():
    try:
        from slack_sdk.webhook import WebhookClient
        from slack_sdk import WebClient
        from knockknock import slack_sender
        import openpyxl
    except ImportError:
        pass
'''
    assert set(extract_imports(source)) >= {"slack_sdk", "knockknock", "openpyxl"}


def test_literal_libraries_to_install_is_detected():
    source = 'libraries_to_install = ["slack_sdk", "knockknock", "openpyxl"]'
    assert set(extract_imports(source)) == {"slack_sdk", "knockknock", "openpyxl"}


def test_literal_package_list_rejects_pip_flags_and_expressions():
    source = '''
libraries_to_install = ["valid_pkg", "--quiet", f"dynamic_{version}", "bad-name"]
unrelated = ["must_not_be_installed"]
'''
    assert set(extract_imports(source)) == {"valid_pkg"}


def test_magic_lines_do_not_block_python_ast_scan():
    source = '''!pip install ignored-runtime-command
def setup():
    import knockknock
'''
    assert extract_imports(source) == ["knockknock"]


if __name__ == "__main__":
    tests = [value for name, value in globals().items()
             if name.startswith("test_") and callable(value)]
    for test in tests:
        test()
    print(f"ALL {len(tests)} TESTS PASSED")
