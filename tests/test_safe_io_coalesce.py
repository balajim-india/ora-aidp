"""Tests for the new coalesce-before-write helpers in aidp_compat.safe_io.

The helpers depend on a Spark DataFrame's ``coalesce`` and write API. We use
a tiny fake-DataFrame fixture so these tests run without a real Spark.
"""
from __future__ import annotations

import os
import sys
from dataclasses import dataclass, field
from typing import Any, List, Optional

import pytest

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, os.path.join(PROJECT_DIR, "aidp_compat"))

from safe_io import (  # type: ignore[import-not-found]
    DEFAULT_TARGET_FILE_MB,
    _estimate_target_partitions,
    safe_save_as_table_coalesced,
    safe_write_parquet_coalesced,
)


# ---------------------------- Fake Spark API --------------------------------
# Minimal duck-typed fakes that mirror what the helpers actually call.

class _FakeWriter:
    def __init__(self, df: "_FakeDF"):
        self.df = df
        self._mode: Optional[str] = None
        self._format: Optional[str] = None
        self._partition_by: List[str] = []
        self._kwargs: dict = {}

    def mode(self, m):
        self._mode = m
        return self

    def format(self, f):
        self._format = f
        return self

    def partitionBy(self, *cols):
        self._partition_by = list(cols)
        return self

    def parquet(self, path, **kwargs):
        self.df._wrote = {
            "path": path,
            "mode": self._mode,
            "partition_by": list(self._partition_by),
            "kwargs": kwargs,
        }

    def saveAsTable(self, name, **kwargs):
        self.df._wrote = {
            "table": name,
            "mode": self._mode,
            "format": self._format,
            "partition_by": list(self._partition_by),
            "kwargs": kwargs,
        }


class _FakeRDD:
    def __init__(self, n: int):
        self._n = n

    def getNumPartitions(self):
        return self._n


@dataclass
class _FakeDF:
    partitions: int = 50
    size_bytes: Optional[int] = None  # if None, _estimate falls back to partitions
    coalesced_to: Optional[int] = None
    cached: bool = False
    counted: bool = False
    unpersisted: bool = False
    _wrote: Optional[dict] = field(default=None)

    @property
    def rdd(self):
        return _FakeRDD(self.partitions)

    @property
    def write(self):
        return _FakeWriter(self)

    @property
    def _jdf(self):
        df = self
        size = self.size_bytes

        # Build a tiny fake JVM-style query execution chain that returns
        # ``size`` bytes when stats() is called.
        class _Stats:
            def sizeInBytes(self_inner):
                return size if size is not None else 0

        class _Plan:
            def stats(self_inner):
                return _Stats()

        class _QE:
            def optimizedPlan(self_inner):
                if size is None:
                    raise RuntimeError("no stats available")
                return _Plan()

        class _JDF:
            def queryExecution(self_inner):
                return _QE()

        return _JDF()

    def coalesce(self, n: int) -> "_FakeDF":
        self.coalesced_to = n
        # Returning self is fine for what the helpers need.
        return self

    def cache(self) -> "_FakeDF":
        self.cached = True
        return self

    def count(self) -> int:
        self.counted = True
        return 0

    def unpersist(self) -> "_FakeDF":
        self.unpersisted = True
        return self


# --------------------- _estimate_target_partitions --------------------------

def test_estimate_uses_size_bytes_when_available():
    # 1 GB DataFrame, 256MB target -> 4 files
    df = _FakeDF(partitions=50, size_bytes=1024 * 1024 * 1024)
    n = _estimate_target_partitions(df, target_mb=256)
    assert n == 4


def test_estimate_clamps_to_current_partitions():
    # Catalyst reports 10 GB, 256MB target -> 40 files. But current partitions
    # is only 8 -- result must clamp to 8 (no shuffle to grow).
    df = _FakeDF(partitions=8, size_bytes=10 * 1024 * 1024 * 1024)
    n = _estimate_target_partitions(df, target_mb=256)
    assert n == 8


def test_estimate_falls_back_to_partition_count_when_no_stats():
    df = _FakeDF(partitions=12, size_bytes=None)
    n = _estimate_target_partitions(df, target_mb=256)
    assert n == 12


def test_estimate_minimum_one():
    df = _FakeDF(partitions=0, size_bytes=None)
    n = _estimate_target_partitions(df, target_mb=256)
    assert n >= 1


# ------------------- safe_write_parquet_coalesced ---------------------------

def test_safe_write_parquet_coalesced_calls_coalesce():
    df = _FakeDF(partitions=200, size_bytes=512 * 1024 * 1024)
    safe_write_parquet_coalesced(
        df, "oci://b@ns/p/", mode="append", target_file_mb=256
    )
    # 512MB / 256MB = 2 -> coalesce(2)
    assert df.coalesced_to == 2
    assert df._wrote == {
        "path": "oci://b@ns/p/",
        "mode": "append",
        "partition_by": [],
        "kwargs": {},
    }


def test_safe_write_parquet_coalesced_with_partitionby():
    df = _FakeDF(partitions=10, size_bytes=None)
    safe_write_parquet_coalesced(
        df, "oci://b@ns/p/", mode="append", partition_by=["decision_date"]
    )
    assert df._wrote["partition_by"] == ["decision_date"]


def test_safe_save_as_table_coalesced_overwrite_caches():
    df = _FakeDF(partitions=20, size_bytes=None)
    safe_save_as_table_coalesced(
        df, "default.t1", mode="overwrite", format="parquet"
    )
    assert df.cached is True
    assert df.counted is True
    assert df.unpersisted is True
    assert df._wrote["table"] == "default.t1"
    assert df._wrote["mode"] == "overwrite"
    assert df._wrote["format"] == "parquet"


def test_safe_save_as_table_coalesced_append_no_cache():
    df = _FakeDF(partitions=20, size_bytes=None)
    safe_save_as_table_coalesced(df, "default.t2", mode="append")
    assert df.cached is False
    assert df.counted is False
    assert df.unpersisted is False


def test_default_target_file_size_is_256():
    # If the constant changes, the test should be updated deliberately.
    assert DEFAULT_TARGET_FILE_MB == 256
