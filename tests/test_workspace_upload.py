#!/usr/bin/env python3
"""
Test workspace upload and OCI Object Storage fallback.

Tests the upload logic extracted from job_migrate.py:
1. upload_file_to_workspace — write a file to AIDP workspace via session.execute()
2. upload_to_object_storage — write a file to OCI Object Storage (fallback)
3. fallback_upload_to_ocs — upload all artifacts to OCS when workspace fails

Usage:
    pytest tests/test_workspace_upload.py -v
    python3 tests/test_workspace_upload.py  # run directly
"""

import asyncio
import base64
import json
import os
import sys
import tempfile
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'scripts'))


# ─── Extracted upload function (mirrors job_migrate.py upload logic) ──

async def upload_file_to_workspace(session, local_file: str, remote_path: str,
                                   log_fn=None, verify_fn=None) -> bool:
    """Upload a local file to the AIDP workspace FUSE filesystem via session.execute().

    Handles chunked upload for large files (base64 > 45000 chars).
    Extracted from job_migrate.py process_notebook() upload block.

    Args:
        session: ClusterSession or compatible object with execute() method
        local_file: path to local file to upload
        remote_path: destination path on workspace (e.g. /Workspace/...)
        log_fn: optional logging function
        verify_fn: optional async verify function(session, remote_path, log_fn) -> bool

    Returns True on success. Raises on failure.
    """
    with open(local_file, 'r') as f:
        content_str = f.read()
    b64 = base64.b64encode(content_str.encode('utf-8')).decode('ascii')
    CHUNK = 45000

    if len(b64) <= CHUNK:
        await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{b64}'))
""", timeout=60)
    else:
        chunks = [b64[i:i+CHUNK] for i in range(0, len(b64), CHUNK)]
        await session.execute(f"""
import base64, builtins, os
os.makedirs(os.path.dirname('{remote_path}'), exist_ok=True)
with builtins.open('{remote_path}', 'wb') as f:
    f.write(base64.b64decode('{chunks[0]}'))
""", timeout=60)
        for chunk in chunks[1:]:
            await session.execute(f"""
import base64, builtins
with builtins.open('{remote_path}', 'ab') as f:
    f.write(base64.b64decode('{chunk}'))
""", timeout=60)

    if log_fn:
        log_fn(f"  Uploaded: {os.path.basename(remote_path)} ({len(content_str):,} chars)")

    # Verify large files
    if len(content_str) > 40000 and verify_fn:
        if not await verify_fn(session, remote_path, log_fn=log_fn):
            raise RuntimeError(f"FUSE verification failed: {remote_path}")

    return True


# ─── Tests ───────────────────────────────────────────────────────────


class TestUploadFileToWorkspace(unittest.TestCase):
    """Test the extracted workspace upload function."""

    def test_small_file_single_chunk(self):
        """Small file should be uploaded in a single execute call."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("hello world")
            tmp_path = f.name

        try:
            result = asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path, "/Workspace/test/file.txt"))
            self.assertTrue(result)
            # Single execute call (no chunking)
            self.assertEqual(session.execute.call_count, 1)
            # Verify the execute call contains base64 decode
            call_code = session.execute.call_args[0][0]
            self.assertIn("base64.b64decode", call_code)
            self.assertIn("/Workspace/test/file.txt", call_code)
        finally:
            os.unlink(tmp_path)

    def test_large_file_chunked(self):
        """File > 45000 base64 chars should be chunked into multiple execute calls."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}

        # Create a file that produces > 45000 base64 chars (~34KB raw)
        large_content = "x" * 35000

        with tempfile.NamedTemporaryFile(mode='w', suffix='.ipynb', delete=False) as f:
            f.write(large_content)
            tmp_path = f.name

        try:
            result = asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path, "/Workspace/test/large.ipynb"))
            self.assertTrue(result)
            # Should have multiple execute calls (first chunk + append chunks)
            self.assertGreater(session.execute.call_count, 1)
            # First call should use 'wb' (write), subsequent should use 'ab' (append)
            first_call = session.execute.call_args_list[0][0][0]
            self.assertIn("'wb'", first_call)
            if session.execute.call_count > 1:
                second_call = session.execute.call_args_list[1][0][0]
                self.assertIn("'ab'", second_call)
        finally:
            os.unlink(tmp_path)

    def test_verify_called_for_large_files(self):
        """Files > 40000 chars should trigger verification."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}
        verify_fn = AsyncMock(return_value=True)

        large_content = "y" * 41000

        with tempfile.NamedTemporaryFile(mode='w', suffix='.ipynb', delete=False) as f:
            f.write(large_content)
            tmp_path = f.name

        try:
            result = asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path, "/Workspace/test/big.ipynb",
                                         verify_fn=verify_fn))
            self.assertTrue(result)
            verify_fn.assert_called_once()
        finally:
            os.unlink(tmp_path)

    def test_verify_not_called_for_small_files(self):
        """Files <= 40000 chars should NOT trigger verification."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}
        verify_fn = AsyncMock(return_value=True)

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("small file")
            tmp_path = f.name

        try:
            asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path, "/Workspace/test/small.txt",
                                         verify_fn=verify_fn))
            verify_fn.assert_not_called()
        finally:
            os.unlink(tmp_path)

    def test_verify_failure_raises(self):
        """Failed verification should raise RuntimeError."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}
        verify_fn = AsyncMock(return_value=False)

        large_content = "z" * 41000

        with tempfile.NamedTemporaryFile(mode='w', suffix='.ipynb', delete=False) as f:
            f.write(large_content)
            tmp_path = f.name

        try:
            with self.assertRaises(RuntimeError) as ctx:
                asyncio.get_event_loop().run_until_complete(
                    upload_file_to_workspace(session, tmp_path, "/Workspace/test/fail.ipynb",
                                             verify_fn=verify_fn))
            self.assertIn("FUSE verification failed", str(ctx.exception))
        finally:
            os.unlink(tmp_path)

    def test_session_execute_failure_propagates(self):
        """If session.execute raises, the error should propagate."""
        session = AsyncMock()
        session.execute.side_effect = Exception("WS disconnected")

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("test")
            tmp_path = f.name

        try:
            with self.assertRaises(Exception) as ctx:
                asyncio.get_event_loop().run_until_complete(
                    upload_file_to_workspace(session, tmp_path, "/Workspace/test/err.txt"))
            self.assertIn("WS disconnected", str(ctx.exception))
        finally:
            os.unlink(tmp_path)

    def test_log_fn_called(self):
        """log_fn should be called with upload details."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}
        logs = []

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("logged upload")
            tmp_path = f.name

        try:
            asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path, "/Workspace/test/log.txt",
                                         log_fn=logs.append))
            self.assertEqual(len(logs), 1)
            self.assertIn("Uploaded", logs[0])
            self.assertIn("log.txt", logs[0])
        finally:
            os.unlink(tmp_path)

    def test_makedirs_in_execute_code(self):
        """Execute code should include os.makedirs for the parent directory."""
        session = AsyncMock()
        session.execute.return_value = {"status": "ok"}

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("dir test")
            tmp_path = f.name

        try:
            asyncio.get_event_loop().run_until_complete(
                upload_file_to_workspace(session, tmp_path,
                                         "/Workspace/deep/nested/path/file.txt"))
            call_code = session.execute.call_args[0][0]
            self.assertIn("os.makedirs", call_code)
        finally:
            os.unlink(tmp_path)


class TestOCIObjectStorageFallback(unittest.TestCase):
    """Test the OCI Object Storage fallback functions."""

    def test_upload_to_object_storage_success(self):
        """upload_to_object_storage should call put_object with correct params."""
        from job_migrate import upload_to_object_storage, OCI_BACKUP_BUCKET, OCI_BACKUP_NAMESPACE

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("test content")
            tmp_path = f.name

        try:
            mock_client = MagicMock()
            with patch('job_migrate._get_os_client', return_value=mock_client):
                logs = []
                result = upload_to_object_storage(tmp_path, "test/key.txt", log_fn=logs.append)

            self.assertTrue(result)
            mock_client.put_object.assert_called_once()
            args = mock_client.put_object.call_args[0]
            self.assertEqual(args[0], OCI_BACKUP_NAMESPACE)
            self.assertEqual(args[1], OCI_BACKUP_BUCKET)
            self.assertEqual(args[2], "test/key.txt")
            self.assertIn("[OCI backup] Uploaded", logs[0])
        finally:
            os.unlink(tmp_path)

    def test_upload_to_object_storage_failure(self):
        """upload_to_object_storage should return False on error."""
        from job_migrate import upload_to_object_storage

        with tempfile.NamedTemporaryFile(mode='w', suffix='.txt', delete=False) as f:
            f.write("test")
            tmp_path = f.name

        try:
            mock_client = MagicMock()
            mock_client.put_object.side_effect = Exception("Bucket not found")
            with patch('job_migrate._get_os_client', return_value=mock_client):
                logs = []
                result = upload_to_object_storage(tmp_path, "test/key.txt", log_fn=logs.append)

            self.assertFalse(result)
            self.assertIn("FAILED", logs[0])
        finally:
            os.unlink(tmp_path)

    def test_fallback_upload_to_ocs_structure(self):
        """fallback_upload_to_ocs should mirror workspace path structure."""
        from job_migrate import fallback_upload_to_ocs

        with tempfile.TemporaryDirectory() as tmpdir:
            files = {
                'final.ipynb': '{"cells": []}',
                'analysis_report.md': '# Analysis',
                'test_report.md': '# Test',
            }
            local_files = []
            for name, content in files.items():
                path = os.path.join(tmpdir, name)
                with open(path, 'w') as f:
                    f.write(content)
                local_files.append((path, name))

            mock_client = MagicMock()
            with patch('job_migrate._get_os_client', return_value=mock_client):
                logs = []
                result = fallback_upload_to_ocs(
                    local_files,
                    output_dir="/Workspace/sid-rao-oracle/aidp-migration-tool-output/test_job/tasks/01_task",
                    migrated_nb_path="/Workspace/sid-rao-oracle/aidp-migration-tool-output/test_job/notebooks/Users/test/nb.ipynb",
                    log_fn=logs.append,
                )

            self.assertTrue(result)
            # 3 task files + 1 migrated notebook copy = 4 put_object calls
            self.assertEqual(mock_client.put_object.call_count, 4)

            # Verify the object keys have /Workspace/ stripped
            keys = [call[0][2] for call in mock_client.put_object.call_args_list]
            for key in keys:
                self.assertFalse(key.startswith("/Workspace/"))
                self.assertTrue(key.startswith("sid-rao-oracle/"))

    def test_fallback_no_migrated_nb_path(self):
        """fallback_upload_to_ocs with empty migrated_nb_path should skip notebook copy."""
        from job_migrate import fallback_upload_to_ocs

        with tempfile.TemporaryDirectory() as tmpdir:
            path = os.path.join(tmpdir, "test.md")
            with open(path, 'w') as f:
                f.write("# Test")

            mock_client = MagicMock()
            with patch('job_migrate._get_os_client', return_value=mock_client):
                result = fallback_upload_to_ocs(
                    [(path, "test.md")],
                    output_dir="/Workspace/out/tasks/t1",
                    migrated_nb_path="",
                )

            self.assertTrue(result)
            # Only 1 call (no notebook copy)
            self.assertEqual(mock_client.put_object.call_count, 1)


if __name__ == "__main__":
    unittest.main()
