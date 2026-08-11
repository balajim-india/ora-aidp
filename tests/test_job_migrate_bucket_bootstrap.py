import json
import sys
from pathlib import Path
from types import SimpleNamespace


sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))

import job_migrate


def test_bucket_bootstrap_adds_original_s3_alias(monkeypatch, tmp_path):
    config_dir = tmp_path / "config"
    config_dir.mkdir()
    (config_dir / "oci_bucket_tenancy_mapping.json").write_text(
        json.dumps({
            "oci-nfs-datascience-feature-bucket": "bmhoofc0wv5e",
            "direct-bucket": "namespace-direct",
        }),
        encoding="utf-8",
    )
    monkeypatch.setattr(job_migrate, "PROJECT_DIR", str(tmp_path))

    exec(
        job_migrate._aidp_compat_bucket_bootstrap_code(),
        {"spark": SimpleNamespace(version="3.5.0")},
    )

    import aidp_compat.s3_compat as s3_compat

    assert s3_compat._bucket_map["nfs-datascience-feature-bucket"] == {
        "oci_bucket": "oci-nfs-datascience-feature-bucket",
        "namespace": "bmhoofc0wv5e",
    }
    assert s3_compat._bucket_map["direct-bucket"] == {
        "oci_bucket": "direct-bucket",
        "namespace": "namespace-direct",
    }
