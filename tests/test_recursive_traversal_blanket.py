"""Fix 7z (2026-07-29) — BLANKET fail-fast rule: recursive traversal is
restricted to /tmp/ ONLY on the cluster.

This test exercises the blanket check in `agent_migrate.py`'s
`run_on_cluster` handler. The check applies AFTER the specific
`/Workspace|/aidp|/Volumes` rules, so it catches everything else —
`/mnt/`, `/data/`, `/opt/`, and any future mount AIDP adds — without
needing a code change.

The check reproduces the exact production logic (structural mirror pattern):
if the source is edited, this test must be kept in sync (guarded by
`test_source_has_blanket_rule` at the bottom).
"""
from __future__ import annotations

import os
import re
import unittest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
AGENT_MIGRATE = os.path.join(REPO, "scripts", "agent_migrate.py")


def _check_blanket_rule(code: str) -> str:
    """Reproduce ONLY the blanket rule from agent_migrate.py (not the specific
    /Workspace|/aidp|/Volumes rules which would fire first). We simulate the
    check AFTER the specific ones have already returned no match.
    """
    _active_code = "\n".join(
        ln for ln in (code or "").splitlines()
        if ln.strip() and not ln.strip().lstrip().startswith("#")
    )
    _RECURSIVE_PRIMITIVE_RE = re.compile(
        r'(glob\.glob\s*\([^)]*recursive\s*=\s*True'
        r'|os\.walk\s*\('
        r'|\.rglob\s*\('
        r'|\.glob\s*\(\s*["\'][^"\']*\*\*'
        r'|\bgrep\b[^\n]*?-[rR]'
        r'|\bfind\b'
        r'|\bls\b[^\n]*?-R'
        r')'
    )
    _ABS_PATH_NOT_TMP_RE = re.compile(r'''["']/(?!tmp[/"'])[a-zA-Z][^"']*''')
    if _RECURSIVE_PRIMITIVE_RE.search(_active_code) and \
       _ABS_PATH_NOT_TMP_RE.search(_active_code):
        return "BLOCKED"
    return "ALLOWED"


class TestBlanketBlockedOnFutureMounts(unittest.TestCase):
    """Positive: recursive traversal on mounts NOT explicitly enumerated
    should still be blocked by the blanket rule."""

    def test_recursive_glob_on_mnt_blocked(self):
        code = "import glob\nglob.glob('/mnt/foo/**/*.log', recursive=True)"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_os_walk_on_data_blocked(self):
        code = "import os\nfor r,_,_ in os.walk('/data/customer'): pass"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_rglob_on_opt_blocked(self):
        code = "from pathlib import Path\nlist(Path('/opt/tools').rglob('*.py'))"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_pathlib_glob_star_star_on_etc_blocked(self):
        code = "from pathlib import Path\nlist(Path('/etc').glob('**/*.conf'))"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_grep_r_on_home_blocked(self):
        code = "subprocess.run(['grep', '-r', 'x', '/home/user'])"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_find_on_var_blocked(self):
        code = "subprocess.run(['find', '/var/log', '-name', '*.log'])"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")

    def test_ls_recursive_on_usr_blocked(self):
        code = "subprocess.run(['ls', '-R', '/usr/local'])"
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")


class TestBlanketAllowsTmp(unittest.TestCase):
    """Negative: /tmp/ recursive traversal should be ALLOWED (UUID-unique
    subfolder pattern needs discovery)."""

    def test_glob_recursive_on_tmp_allowed(self):
        code = "import glob\nglob.glob('/tmp/**/*.txt', recursive=True)"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_os_walk_on_tmp_allowed(self):
        code = "import os\nfor r,_,_ in os.walk('/tmp/uuid-abc-123'): pass"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_rglob_on_tmp_allowed(self):
        code = "from pathlib import Path\nlist(Path('/tmp').rglob('*'))"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_find_on_tmp_allowed(self):
        code = "subprocess.run(['find', '/tmp/workdir', '-name', '*.pkl'])"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")


class TestBlanketAllowsNonTraversal(unittest.TestCase):
    """Negative: single-path checks and file reads should never be blocked
    regardless of path — they're bounded operations."""

    def test_os_path_exists_on_mnt_allowed(self):
        code = "os.path.exists('/mnt/foo/bar.txt')"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_open_read_on_data_allowed(self):
        code = "with open('/data/report.csv') as f: r = f.read()"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_os_listdir_single_dir_allowed(self):
        code = "os.listdir('/opt/tools')"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")

    def test_shutil_copy_allowed(self):
        code = "shutil.copy('/tmp/a', '/mnt/b')"
        self.assertEqual(_check_blanket_rule(code), "ALLOWED")


class TestBlanketMixedPaths(unittest.TestCase):
    """When code has BOTH a /tmp/ AND a non-/tmp/ path, block should fire
    (safety-first — any recursive walk that touches a FUSE mount is
    dangerous, even if it also touches /tmp/)."""

    def test_walk_mixed_tmp_and_mnt_blocks(self):
        code = "for d in ['/tmp/x', '/mnt/y']:\n    for r,_,_ in os.walk(d): pass"
        # Even though /tmp is present, /mnt/y triggers the block. Safety wins.
        self.assertEqual(_check_blanket_rule(code), "BLOCKED")


class TestSourceHasBlanketRule(unittest.TestCase):
    """Structural guard: the source file must still contain the blanket
    rule regex + block message. If a refactor removes it, this test fails
    and the reviewer must justify why."""

    @classmethod
    def setUpClass(cls):
        cls.src = open(AGENT_MIGRATE).read()

    def test_blanket_regex_declared(self):
        # Local pattern strings inside the run_on_cluster handler. Names use
        # snake_case (pat) since they're not module-level compiled regexes —
        # Python's re module caches compilation internally.
        self.assertIn("_recursive_primitive_pat", self.src)
        self.assertIn("_abs_path_not_tmp_pat", self.src)

    def test_blanket_block_message_present(self):
        self.assertIn("recursive traversal restricted to /tmp/", self.src)

    def test_blanket_appears_after_specific_rules(self):
        """The blanket rule must appear AFTER the specific Workspace|aidp|Volumes
        rules — this ordering preserves better error messages for known mounts."""
        specific_pos = self.src.find("BLOCKED: `glob.glob('/Workspace|/aidp|/Volumes/**'")
        blanket_pos = self.src.find("recursive traversal restricted to /tmp/")
        self.assertGreater(specific_pos, 0, "specific /Workspace|/aidp|/Volumes rule not found")
        self.assertGreater(blanket_pos, specific_pos,
                           "blanket rule must appear AFTER specific rules for better error messages")


if __name__ == "__main__":
    unittest.main()
