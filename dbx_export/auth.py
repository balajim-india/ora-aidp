"""OCI signer + region helpers.

Self-contained so the dbx_export package doesn't take a hard dependency on
scripts/aidp_executor.py. Mirrors the auth logic there (API key or security
token), per the project's API-key-only feedback memory.
"""

from __future__ import annotations

import os

import oci

DEFAULT_OCI_PROFILE = "NAVI"
DEFAULT_LAKE_OCID = (
    "ocid1.aidataplatform.oc1.ap-mumbai-1."
    "amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq"
)
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"

# Legacy 3-letter region codes -> canonical OCI region names. MUST stay in
# sync with scripts/aidp_executor.py::REGION_MAP: both maps feed
# region_from_ocid-style helpers whose result selects the AIDP API endpoint
# (https://aidp.<region>.oci.oraclecloud.com) — if they disagree, the
# exporter and the migrator resolve the same lake OCID to different control
# planes. A test asserts they are identical
# (tests/test_cluster_shape_mapping.py).
REGION_MAP = {
    "iad": "us-ashburn-1", "phx": "us-phoenix-1", "fra": "eu-frankfurt-1",
    "lhr": "uk-london-1", "bom": "ap-mumbai-1", "hyd": "ap-hyderabad-1",
    "sin": "ap-singapore-1", "nrt": "ap-tokyo-1", "syd": "ap-sydney-1",
    "gru": "sa-saopaulo-1", "yyz": "ca-toronto-1", "icn": "ap-seoul-1",
}


def _resolve_config_path(explicit: str | None) -> str | None:
    """Pick the OCI config file to load.

    Precedence:
      1. Explicit --oci-config-path argument
      2. $OCI_CONFIG_FILE env var
      3. ~/.oci/config (laptop default)
    Returns None to let oci.config.from_file fall back to its own default.

    When running from an AIDP notebook, callers should set the env var
    OCI_CONFIG_FILE (or pass --oci-config-path) to point at their
    workspace-resident OCI config — paths vary per user / deployment.
    """
    if explicit:
        return os.path.expanduser(explicit)
    env_path = os.environ.get("OCI_CONFIG_FILE")
    if env_path:
        return os.path.expanduser(env_path)
    laptop = os.path.expanduser("~/.oci/config")
    if os.path.isfile(laptop):
        return laptop
    return None


def get_oci_signer(profile: str = DEFAULT_OCI_PROFILE, config_path: str | None = None):
    """Build an OCI signer. Supports API key and security token profiles.

    Returns (config, signer). Auth type detected from profile contents:
      security_token_file → SecurityTokenSigner
      otherwise           → API key Signer

    Searches for the OCI config file in this order:
      1. config_path argument (if provided)
      2. $OCI_CONFIG_FILE env var
      3. ~/.oci/config (laptop)
    """
    resolved = _resolve_config_path(config_path)
    if resolved:
        config = oci.config.from_file(file_location=resolved, profile_name=profile)
    else:
        config = oci.config.from_file(profile_name=profile)
    if config.get("security_token_file"):
        from oci.auth.signers import SecurityTokenSigner

        token_path = os.path.expanduser(config["security_token_file"])
        with open(token_path) as f:
            token = f.read().strip()
        private_key = oci.signer.load_private_key_from_file(
            os.path.expanduser(config["key_file"]),
            config.get("pass_phrase"),
        )
        signer = SecurityTokenSigner(token=token, private_key=private_key)
    else:
        signer = oci.signer.Signer(
            tenancy=config["tenancy"],
            user=config["user"],
            fingerprint=config["fingerprint"],
            private_key_file_location=config["key_file"],
            private_key_content=config.get("key_content"),
        )
    return config, signer


def region_from_ocid(lake_ocid: str) -> str:
    """OCID format: ocid1.<rt>.<realm>.<region>.<unique>. parts[3] is region.

    Raises ValueError for malformed OCIDs. The region selects the AIDP API
    endpoint, so silently defaulting to some region would send a typo'd
    OCID's requests to the wrong control plane. Fail loud at the source.
    """
    parts = lake_ocid.split(".")
    if len(parts) > 3 and parts[3]:
        region = parts[3]
        return REGION_MAP.get(region, region)
    raise ValueError(
        f"malformed lake OCID {lake_ocid!r}: expected "
        f"'ocid1.<type>.<realm>.<region>.<id>' (cannot derive a region)")


def aidp_base_url(lake_ocid: str) -> str:
    region = region_from_ocid(lake_ocid)
    return f"https://aidp.{region}.oci.oraclecloud.com/20240831/dataLakes/{lake_ocid}"


def aidp_workspace_url(lake_ocid: str, workspace_id: str) -> str:
    return f"{aidp_base_url(lake_ocid)}/workspaces/{workspace_id}"
