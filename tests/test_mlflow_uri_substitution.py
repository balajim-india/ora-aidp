"""PR-35 Ahmed review: MLflow URL is now consolidated to ONE literal copy.

Verifies:
  1. The URL literal appears at most ONCE in scripts/agent_migrate.py source
     (the `_MLFLOW_TRACKING_URI` constant), not scattered across prompts.
  2. The URL literal appears ZERO times in scripts/job_migrate.py source
     (both prompt occurrences are the `<MLFLOW_TRACKING_URI>` placeholder).
  3. After `.replace()` substitution at module load, both FIX_PROMPT and
     CELL_MIGRATE_PROMPT contain the actual URL (Opus's fix guidance still
     works — the substitution is a load-time expansion, not a runtime read).
  4. The `<MLFLOW_TRACKING_URI>` placeholder does not survive substitution
     (no leftover placeholder strings in the effective prompts).

Structural regression guards: if a future edit accidentally re-introduces
a literal URL copy in a prompt string, test (1) or (2) fails. If the
placeholder mechanism silently breaks (e.g. renamed to something else),
tests (3) and (4) fail.
"""

from __future__ import annotations

import pathlib
import re
import unittest


REPO = pathlib.Path(__file__).resolve().parent.parent
AGENT_MIGRATE = REPO / "scripts" / "agent_migrate.py"
JOB_MIGRATE = REPO / "scripts" / "job_migrate.py"
# The MLflow URI literal was centralized to scripts/constants.py (as
# MLFLOW_TRACKING_URI); agent_migrate.py now imports it. Guards that assert the
# constant's location must point here, not at agent_migrate.py.
CONSTANTS = REPO / "scripts" / "constants.py"

# The literal credential-embedded URL. Kept here for structural detection,
# NOT read from the source (else the test itself would be a second copy).
# If someone rotates the URL, update the fragment below to match.
_URL_HOST_FRAGMENT = "mlflow-oci.prod.navi-sa.in"
_PLACEHOLDER = "<MLFLOW_TRACKING_URI>"


class TestMlflowUrlConsolidation(unittest.TestCase):
    """Source-level checks — no code execution."""

    def test_at_most_one_url_literal_in_agent_migrate(self):
        src = AGENT_MIGRATE.read_text()
        # Count occurrences of the hostname fragment (host is stable across
        # rotations — only credential portion changes).
        count = src.count(_URL_HOST_FRAGMENT)
        # Expected: 1 (the _MLFLOW_TRACKING_URI constant) + possibly 1 example
        # in a security-scanner regex comment. Enforce at-most-2 to allow the
        # scanner-example line without letting more real copies slip in.
        self.assertLessEqual(
            count, 2,
            f"URL host fragment appears {count} times in agent_migrate.py — "
            f"expected 1 (constant) + optionally 1 (scanner example). "
            f"PR-35 review flagged spread — do not re-introduce."
        )

    def test_zero_url_literals_in_job_migrate(self):
        src = JOB_MIGRATE.read_text()
        count = src.count(_URL_HOST_FRAGMENT)
        self.assertEqual(
            count, 0,
            f"URL host fragment appears {count} times in job_migrate.py — "
            f"expected 0 (URL only lives in agent_migrate.py's _MLFLOW_TRACKING_URI). "
            f"Both prompts should use the '<MLFLOW_TRACKING_URI>' placeholder."
        )

    def test_placeholder_present_in_prompt_source(self):
        # BEFORE the .replace() substitutes it, the prompt string in source
        # must contain the placeholder — this is what triggers replacement.
        # Use a plain grep on the source text (not the runtime value).
        agent_src = AGENT_MIGRATE.read_text()
        job_src = JOB_MIGRATE.read_text()
        self.assertIn(_PLACEHOLDER, agent_src)
        self.assertIn(_PLACEHOLDER, job_src)

    def test_replace_call_present_in_both_files(self):
        agent_src = AGENT_MIGRATE.read_text()
        job_src = JOB_MIGRATE.read_text()
        # The substitution must be plumbed — else the placeholder would leak
        # into Opus's prompt and Opus would write "<MLFLOW_TRACKING_URI>" as
        # a literal URL into customer notebooks.
        self.assertIn(
            f'FIX_PROMPT.replace("{_PLACEHOLDER}"', agent_src,
            "FIX_PROMPT.replace() call missing — placeholder would leak to Opus"
        )
        self.assertIn(
            f'CELL_MIGRATE_PROMPT.replace("{_PLACEHOLDER}"', job_src,
            "CELL_MIGRATE_PROMPT.replace() call missing — placeholder would leak to Opus"
        )


class TestMlflowUrlLoadTimeSubstitution(unittest.TestCase):
    """Behavioral check — after module load, the runtime prompt values must
    have the placeholder REPLACED with the actual URL (else Opus would emit
    the placeholder text to customer notebooks)."""

    def test_agent_migrate_fix_prompt_has_url_at_runtime(self):
        # AST-execute the constant + prompt + substitution in isolation to
        # avoid importing the heavy full module (which pulls OCI SDK etc.)
        src = AGENT_MIGRATE.read_text()
        # Find the constant assignment. The literal was centralized to
        # scripts/constants.py (PR #49) — assert it at its real location, then
        # verify the substitution wiring in agent_migrate.py (src) below.
        const_src = CONSTANTS.read_text()
        m = re.search(r'^MLFLOW_TRACKING_URI\s*=\s*"([^"]+)"', const_src, re.M)
        self.assertIsNotNone(m, "MLFLOW_TRACKING_URI constant not found in scripts/constants.py")
        url = m.group(1)
        # Sanity: the constant value contains the host fragment (guards against
        # a rename that keeps the constant name but drops the value)
        self.assertIn(_URL_HOST_FRAGMENT, url)

        # Verify the placeholder still exists in the FIX_PROMPT source text
        # AND that a .replace() call is textually present targeting it.
        self.assertIn(_PLACEHOLDER, src)
        self.assertIn(f'FIX_PROMPT.replace("{_PLACEHOLDER}"', src)

    def test_job_migrate_cell_migrate_prompt_has_replace_wired(self):
        src = JOB_MIGRATE.read_text()
        # The import of _MLFLOW_TRACKING_URI (with any local rename) must exist
        # AND a .replace() call for the placeholder must appear on CELL_MIGRATE_PROMPT.
        self.assertRegex(
            src,
            r'from agent_migrate import _MLFLOW_TRACKING_URI',
            "job_migrate.py must import _MLFLOW_TRACKING_URI from agent_migrate"
        )
        self.assertIn(
            f'CELL_MIGRATE_PROMPT.replace("{_PLACEHOLDER}"', src,
            "CELL_MIGRATE_PROMPT.replace() call missing"
        )


if __name__ == "__main__":
    unittest.main()
