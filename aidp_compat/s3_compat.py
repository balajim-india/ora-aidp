"""
AIDP S3 Compat - Route S3 object reads/writes through OCI Object Storage.
Translates S3 bucket names to OCI using the bucket mapping JSON.
"""
import os
import json
from typing import Optional

# Path to bucket mapping. Authoritative source is
# `config/oci_bucket_tenancy_mapping.json` at the repo root — a flat map of
#   {bucket_name: namespace}
# where bucket_name is either the S3 bucket (kept identical on OCI) or the
# OCI-prefixed form `oci-<s3_bucket>` (the convention used when the OCI
# migration prepended "oci-" to avoid collisions with S3-only buckets).
# `_load_mapping()` normalises both forms so callers can look up by the
# ORIGINAL S3 bucket name and receive `(oci_bucket, namespace)`.
#
# Historical note: earlier this file read
# `reports/s3_to_oci_bucket_mapping.csv` with columns (s3_bucket, oci_bucket,
# oci_namespace). That CSV was retired when the mapping moved to JSON but the
# reader was never updated — resulting in a silently empty mapping and every
# read/write raising KeyError. This module now reads the JSON directly.
_MAPPING_FILE = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
    "config", "oci_bucket_tenancy_mapping.json"
)

_bucket_map: Optional[dict] = None
_oci_client = None  # cached ObjectStorageClient — avoids re-reading config + key on every call

# Standard AIDP OCI CLI config location. Override via OCI_CONFIG_FILE / OCI_CONFIG_PROFILE
# env vars for non-default deployments.
_AIDP_OCI_CONFIG_FILE = os.environ.get(
    "OCI_CONFIG_FILE", "/Workspace/sachin-connection-keys/Config"
)
_AIDP_OCI_CONFIG_PROFILE = os.environ.get("OCI_CONFIG_PROFILE", "DEFAULT")


def _load_mapping() -> dict:
    """Load S3 → OCI bucket mapping from JSON. Cached after first load.

    JSON shape (flat map, verbatim from `config/oci_bucket_tenancy_mapping.json`):
        {"<bucket_name>": "<oci_namespace>", ...}

    Loaded WITHOUT normalisation — every entry is stored under its raw key
    (which is the OCI bucket name). Name-convention resolution happens at
    LOOKUP time inside `_translate_bucket`, which tries multiple candidate
    keys for a given S3 bucket. This keeps the loader simple and lets us
    handle multiple naming conventions (see `_translate_bucket` docstring).

    Silent-failure paths (return empty map, KeyError surfaces downstream):
      - File missing on disk
      - File is not valid JSON
      - File is JSON but not a dict at top level
    """
    global _bucket_map
    if _bucket_map is not None:
        return _bucket_map
    _bucket_map = {}
    if not os.path.exists(_MAPPING_FILE):
        return _bucket_map
    with open(_MAPPING_FILE, encoding="utf-8") as f:
        try:
            raw = json.load(f)
        except json.JSONDecodeError:
            return _bucket_map
    if not isinstance(raw, dict):
        return _bucket_map
    for key, namespace in raw.items():
        key = str(key).strip()
        namespace = str(namespace).strip() if namespace is not None else ""
        if key and namespace:
            _bucket_map[key] = {"oci_bucket": key, "namespace": namespace}
    return _bucket_map


# Candidate-generator: given an S3 bucket name in customer code, produce the
# ordered list of lookup keys to try against the mapping. Ordered from most
# specific (exact) to convention-suffix / convention-prefix. First hit wins.
#
# Naming conventions observed in the mapping file (verified 2026-07-25):
#   - Direct: bucket name kept identical (e.g. `prithvi-v2-bucket`).
#   - Prefix rename: `oci-<s3name>` — 143 entries. e.g.
#       S3 `blizzard-ml-aggregator-store-navi-prod`
#       OCI `oci-blizzard-ml-aggregator-store-navi-prod`
#   - Suffix rename: `<s3name>-oci` — 6 entries. e.g.
#       S3 `navi-ds-data-store`
#       OCI `navi-ds-data-store-oci`
# The candidate order below is chosen so a direct-name hit ALWAYS wins over
# a convention-rename — otherwise a customer bucket happening to share a
# name with a prefix/suffix'd bucket would misroute.
def _translate_candidates(s3_bucket: str):
    """Return the ordered list of candidate keys to try for a given S3 name."""
    return [
        s3_bucket,                     # direct — highest priority
        f"oci-{s3_bucket}",            # prefix rename (most common)
        f"{s3_bucket}-oci",            # suffix rename (less common)
    ]


def _translate_bucket(s3_bucket: str) -> tuple:
    """Translate an S3 bucket name to (oci_bucket, namespace).

    Tries multiple candidate keys against the mapping (see
    `_translate_candidates`) so callers can use their ORIGINAL S3 bucket
    name transparently regardless of whether the OCI-side rename applied a
    prefix (`oci-<name>`) or suffix (`<name>-oci`).

    Returns:
        (oci_bucket_name, namespace) — the ACTUAL OCI bucket name (may
        include the naming convention prefix/suffix) and its namespace.

    Raises:
        KeyError: no candidate resolved. Message includes the exact
        candidates that were tried so the operator can see what needs to be
        added to the mapping file.
    """
    mapping = _load_mapping()
    for candidate in _translate_candidates(s3_bucket):
        if candidate in mapping:
            entry = mapping[candidate]
            return entry["oci_bucket"], entry["namespace"]
    # No hit — surface every candidate that was tried so the operator can
    # act (either extend the JSON with a new entry OR add a new naming
    # convention to _translate_candidates).
    tried = _translate_candidates(s3_bucket)
    raise KeyError(
        f"S3 bucket {s3_bucket!r} not found in OCI bucket mapping. "
        f"Tried candidate keys (none matched): {tried}. "
        f"Add an entry to `config/oci_bucket_tenancy_mapping.json` or "
        f"extend the candidate list in aidp_compat.s3_compat._translate_"
        f"candidates if a new naming convention is in use."
    )


def _get_oci_client():
    """Return a cached OCI ObjectStorageClient using API key auth.

    Reads OCI CLI config from _AIDP_OCI_CONFIG_FILE (default
    /Workspace/sachin-connection-keys/Config, profile DEFAULT) and constructs
    a Signer from the referenced API key. Override via OCI_CONFIG_FILE /
    OCI_CONFIG_PROFILE env vars.

    NEVER uses oci.auth.signers.get_resource_principals_signer() — resource
    principal has known failure modes on AIDP and is forbidden by project
    policy.

    Caching avoids re-reading config + key file on every read/write call.
    The client is constructed on first use only.
    """
    global _oci_client
    if _oci_client is None:
        import oci
        config = oci.config.from_file(_AIDP_OCI_CONFIG_FILE, _AIDP_OCI_CONFIG_PROFILE)
        signer = oci.signer.Signer(
            tenancy=config["tenancy"],
            user=config["user"],
            fingerprint=config["fingerprint"],
            private_key_file_location=config["key_file"],
            pass_phrase=oci.config.get_config_value_or_default(config, "pass_phrase"),
        )
        _oci_client = oci.object_storage.ObjectStorageClient(config=config, signer=signer)
    return _oci_client


def read_s3_object(bucket: str, key: str) -> bytes:
    """Read an S3 object by routing through OCI Object Storage.

    Translates the S3 bucket name to OCI using the bucket mapping,
    then reads via the OCI Object Storage client with API key auth.

    Args:
        bucket: S3 bucket name
        key: S3 object key

    Returns:
        Object contents as bytes
    """
    oci_bucket, namespace = _translate_bucket(bucket)
    client = _get_oci_client()
    response = client.get_object(namespace_name=namespace, bucket_name=oci_bucket, object_name=key)
    return response.data.content


def write_s3_object(bucket: str, key: str, data: bytes) -> None:
    """Write bytes to OCI Object Storage using the S3 bucket mapping.

    Args:
        bucket: S3 bucket name
        key: S3 object key
        data: Bytes to write
    """
    import io
    oci_bucket, namespace = _translate_bucket(bucket)
    client = _get_oci_client()
    client.put_object(
        namespace_name=namespace,
        bucket_name=oci_bucket,
        object_name=key,
        put_object_body=io.BytesIO(data),
    )
