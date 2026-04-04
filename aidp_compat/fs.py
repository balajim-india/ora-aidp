"""
AIDP File System Utils - Replacement for dbutils.fs
====================================================
Maps Databricks DBFS operations to:
1. OCI Object Storage (for oci:// and s3:// paths) via Hadoop FS
2. HDFS (for hdfs:// paths)
3. Local filesystem (for /tmp, file://, /Workspace paths)
4. AIDP workspace storage (for dbfs:/ paths -> mapped to OCI)

Confirmed AIDP environment (tested 2026-03-22):
- Hadoop FS via Spark JVM: AVAILABLE
- OCI HDFS connector (BmcFilesystem): AVAILABLE
- oci:// scheme: WORKS with resource principal auth
- fs.oci.client.auth.resourceprincipal = true
- fs.oci.client.custom.client = LakeSharingObjectStorageClient
- /Workspace filesystem: direct local access

Path Translation:
- dbfs:/mnt/<mount>/<path> -> oci://<bucket>@<namespace>/<path>
- s3://bucket/path -> oci://bucket@namespace/path (via mount mapping)
- /dbfs/path -> oci://workspace-bucket@namespace/path
"""

import os
import json
import subprocess
from dataclasses import dataclass
from typing import List, Optional


@dataclass
class FileInfo:
    """Mirrors Databricks FileInfo."""
    path: str
    name: str
    size: int
    modificationTime: int = 0
    isDir: bool = False
    isFile: bool = True


@dataclass
class MountInfo:
    """Mirrors Databricks MountInfo."""
    mountPoint: str
    source: str
    encryptionType: str = ""


class AIDPFileSystemUtils:
    """Drop-in replacement for dbutils.fs on AIDP."""

    def __init__(self, spark=None):
        self._spark = spark
        self._mounts = {}
        self._mount_config_file = os.environ.get(
            "AIDP_MOUNT_CONFIG",
            "/opt/aidp/config/mounts.json"
        )
        self._load_mount_config()

    def _load_mount_config(self):
        """Load mount point mappings from config."""
        # Check environment variable overrides
        mount_json = os.environ.get("AIDP_MOUNTS_JSON")
        if mount_json:
            try:
                self._mounts = json.loads(mount_json)
                return
            except json.JSONDecodeError:
                pass

        # Check config file
        if os.path.exists(self._mount_config_file):
            with open(self._mount_config_file) as f:
                self._mounts = json.load(f)

    def _translate_path(self, path: str) -> str:
        """Translate Databricks paths to AIDP-compatible paths."""
        # Strip dbfs: prefix
        if path.startswith("dbfs:"):
            path = path[5:]

        # Handle /dbfs/ prefix
        if path.startswith("/dbfs/"):
            path = path[5:]

        # Handle mount points: /mnt/<mount_name>/... -> oci://...
        if path.startswith("/mnt/"):
            parts = path.split("/", 3)
            if len(parts) >= 3:
                mount_name = parts[2]
                remainder = parts[3] if len(parts) > 3 else ""
                mount_key = f"/mnt/{mount_name}"

                if mount_key in self._mounts:
                    oci_base = self._mounts[mount_key]
                    return f"{oci_base.rstrip('/')}/{remainder}" if remainder else oci_base

        # Handle s3:// paths - translate to oci:// if mapping exists
        if path.startswith("s3://") or path.startswith("s3a://"):
            s3_bucket = path.split("/")[2]
            s3_key = "/".join(path.split("/")[3:])
            s3_mount_key = f"s3://{s3_bucket}"

            if s3_mount_key in self._mounts:
                oci_base = self._mounts[s3_mount_key]
                return f"{oci_base.rstrip('/')}/{s3_key}" if s3_key else oci_base

        # Already an OCI path
        if path.startswith("oci://"):
            return path

        return path

    def _get_hadoop_fs(self):
        """Get Hadoop FileSystem from Spark context."""
        if self._spark is None:
            raise RuntimeError("SparkSession not available for filesystem operations")

        jvm = self._spark._jvm
        hadoop_conf = self._spark._jsc.hadoopConfiguration()
        return jvm.org.apache.hadoop.fs.FileSystem.get(hadoop_conf)

    def ls(self, path: str) -> List[FileInfo]:
        """List contents of a directory."""
        translated = self._translate_path(path)

        # Use Hadoop FileSystem API via Spark
        if self._spark and (translated.startswith("oci://") or translated.startswith("hdfs://") or translated.startswith("/")):
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                uri = jvm.java.net.URI(translated)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                hadoop_path = jvm.org.apache.hadoop.fs.Path(translated)
                statuses = fs.listStatus(hadoop_path)

                results = []
                for status in statuses:
                    file_path = str(status.getPath().toString())
                    name = str(status.getPath().getName())
                    results.append(FileInfo(
                        path=file_path,
                        name=name,
                        size=int(status.getLen()),
                        modificationTime=int(status.getModificationTime()),
                        isDir=bool(status.isDirectory()),
                        isFile=bool(status.isFile())
                    ))
                return results
            except Exception as e:
                raise FileNotFoundError(f"Cannot list {translated}: {e}")

        # Fallback to local filesystem
        if os.path.isdir(translated):
            results = []
            for name in os.listdir(translated):
                full = os.path.join(translated, name)
                stat = os.stat(full)
                results.append(FileInfo(
                    path=full,
                    name=name,
                    size=stat.st_size,
                    modificationTime=int(stat.st_mtime * 1000),
                    isDir=os.path.isdir(full),
                    isFile=os.path.isfile(full)
                ))
            return results

        raise FileNotFoundError(f"Path not found: {translated}")

    def cp(self, src: str, dst: str, recurse: bool = False) -> bool:
        """Copy a file or directory."""
        src_t = self._translate_path(src)
        dst_t = self._translate_path(dst)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                src_path = jvm.org.apache.hadoop.fs.Path(src_t)
                dst_path = jvm.org.apache.hadoop.fs.Path(dst_t)
                src_uri = jvm.java.net.URI(src_t)
                src_fs = jvm.org.apache.hadoop.fs.FileSystem.get(src_uri, hadoop_conf)
                dst_uri = jvm.java.net.URI(dst_t)
                dst_fs = jvm.org.apache.hadoop.fs.FileSystem.get(dst_uri, hadoop_conf)

                jvm.org.apache.hadoop.fs.FileUtil.copy(
                    src_fs, src_path, dst_fs, dst_path, False, hadoop_conf
                )
                return True
            except Exception as e:
                raise IOError(f"Copy failed: {e}")

        # Local fallback
        import shutil
        if recurse and os.path.isdir(src_t):
            shutil.copytree(src_t, dst_t)
        else:
            os.makedirs(os.path.dirname(dst_t), exist_ok=True)
            shutil.copy2(src_t, dst_t)
        return True

    def mv(self, src: str, dst: str, recurse: bool = False) -> bool:
        """Move a file or directory."""
        src_t = self._translate_path(src)
        dst_t = self._translate_path(dst)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                src_path = jvm.org.apache.hadoop.fs.Path(src_t)
                dst_path = jvm.org.apache.hadoop.fs.Path(dst_t)
                uri = jvm.java.net.URI(src_t)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                return bool(fs.rename(src_path, dst_path))
            except Exception as e:
                raise IOError(f"Move failed: {e}")

        import shutil
        shutil.move(src_t, dst_t)
        return True

    def rm(self, path: str, recurse: bool = False) -> bool:
        """Remove a file or directory."""
        translated = self._translate_path(path)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                uri = jvm.java.net.URI(translated)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                hadoop_path = jvm.org.apache.hadoop.fs.Path(translated)
                return bool(fs.delete(hadoop_path, recurse))
            except Exception as e:
                raise IOError(f"Remove failed: {e}")

        import shutil
        if recurse and os.path.isdir(translated):
            shutil.rmtree(translated)
        elif os.path.exists(translated):
            os.remove(translated)
        return True

    def mkdirs(self, path: str) -> bool:
        """Create directory and parents."""
        translated = self._translate_path(path)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                uri = jvm.java.net.URI(translated)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                hadoop_path = jvm.org.apache.hadoop.fs.Path(translated)
                return bool(fs.mkdirs(hadoop_path))
            except Exception as e:
                raise IOError(f"mkdirs failed: {e}")

        os.makedirs(translated, exist_ok=True)
        return True

    def head(self, path: str, max_bytes: int = 65536) -> str:
        """Read the first max_bytes of a file as a string."""
        translated = self._translate_path(path)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                uri = jvm.java.net.URI(translated)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                hadoop_path = jvm.org.apache.hadoop.fs.Path(translated)

                stream = fs.open(hadoop_path)
                buf = bytearray(max_bytes)
                bytes_read = stream.read(buf, 0, max_bytes)
                stream.close()

                if bytes_read > 0:
                    return bytes(buf[:bytes_read]).decode('utf-8')
                return ""
            except Exception as e:
                raise IOError(f"head failed: {e}")

        with open(translated, 'r') as f:
            return f.read(max_bytes)

    def put(self, path: str, contents: str, overwrite: bool = False) -> bool:
        """Write string contents to a file."""
        translated = self._translate_path(path)

        if self._spark:
            try:
                jvm = self._spark._jvm
                hadoop_conf = self._spark._jsc.hadoopConfiguration()
                uri = jvm.java.net.URI(translated)
                fs = jvm.org.apache.hadoop.fs.FileSystem.get(uri, hadoop_conf)
                hadoop_path = jvm.org.apache.hadoop.fs.Path(translated)

                if not overwrite and fs.exists(hadoop_path):
                    raise FileExistsError(f"File already exists: {translated}")

                stream = fs.create(hadoop_path, True)
                stream.write(contents.encode('utf-8'))
                stream.close()
                return True
            except FileExistsError:
                raise
            except Exception as e:
                raise IOError(f"put failed: {e}")

        mode = 'w' if overwrite else 'x'
        os.makedirs(os.path.dirname(translated), exist_ok=True)
        with open(translated, mode) as f:
            f.write(contents)
        return True

    def mount(self, source: str, mount_point: str, encryption_type: str = "",
              owner: str = None, extra_configs: dict = None) -> bool:
        """Register a mount point mapping.

        On AIDP, this adds a path mapping rather than a real FUSE mount.
        The mapping is stored in memory and optionally persisted to config.
        """
        self._mounts[mount_point] = source
        print(f"[AIDP] Mount registered: {mount_point} -> {source}")
        print(f"[AIDP] Note: This is a path mapping, not a FUSE mount.")

        if extra_configs:
            # Store extra configs for credential reference
            for key, val in extra_configs.items():
                env_key = f"AIDP_MOUNT_{mount_point.replace('/', '_')}_{key}".upper()
                os.environ[env_key] = str(val)

        return True

    def unmount(self, mount_point: str) -> bool:
        """Remove a mount point mapping."""
        if mount_point in self._mounts:
            del self._mounts[mount_point]
            print(f"[AIDP] Mount removed: {mount_point}")
            return True
        return False

    def mounts(self) -> List[MountInfo]:
        """List all current mount point mappings."""
        return [
            MountInfo(mountPoint=mp, source=src)
            for mp, src in self._mounts.items()
        ]

    def refreshMounts(self) -> bool:
        """Reload mount config from file."""
        self._load_mount_config()
        return True

    def updateMount(self, source: str, mount_point: str, encryption_type: str = "",
                    owner: str = None, extra_configs: dict = None) -> bool:
        """Update an existing mount point."""
        return self.mount(source, mount_point, encryption_type, owner, extra_configs)

    def help(self, method: str = None):
        """Print help for fs utilities."""
        methods = {
            "cp": "cp(src, dst, recurse=False) - Copy files",
            "head": "head(file, maxBytes=65536) - Read first bytes of a file",
            "ls": "ls(dir) - List directory contents",
            "mkdirs": "mkdirs(dir) - Create directory with parents",
            "mount": "mount(source, mountPoint, ...) - Register mount mapping",
            "mounts": "mounts() - List mount mappings",
            "mv": "mv(src, dst, recurse=False) - Move files",
            "put": "put(file, contents, overwrite=False) - Write string to file",
            "refreshMounts": "refreshMounts() - Reload mount config",
            "rm": "rm(dir, recurse=False) - Remove file/directory",
            "unmount": "unmount(mountPoint) - Remove mount mapping",
            "updateMount": "updateMount(source, mountPoint, ...) - Update mount",
        }
        if method and method in methods:
            print(methods[method])
        else:
            print("dbutils.fs - AIDP File System Utils")
            print("=" * 40)
            for name, desc in sorted(methods.items()):
                print(f"  {desc}")
