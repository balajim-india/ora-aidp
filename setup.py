import re
from pathlib import Path
from setuptools import setup

# Single source of truth for version: aidp_compat/__init__.py's __version__.
# Regex-read (not import) so setup.py doesn't have to satisfy runtime imports
# during build.
_init = (Path(__file__).parent / "aidp_compat" / "__init__.py").read_text()
_m = re.search(r'^__version__\s*=\s*["\']([^"\']+)["\']', _init, re.M)
if not _m:
    raise RuntimeError("Could not read __version__ from aidp_compat/__init__.py")
VERSION = _m.group(1)

setup(
    name="aidp_compat",
    version=VERSION,
    packages=["aidp_compat"],
    description="AIDP Compatibility Layer for Databricks DBUtils",
    python_requires=">=3.9",
)
