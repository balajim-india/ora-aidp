# Migration Throttling — Surviving 2,500 Parallel Jobs

This runbook explains how to use the `aidp_compat` v0.5.0 hardening to
prevent OCI Object Storage **HTTP 429** + **OCI Java SDK CircuitBreaker
OPEN** failures during large-scale Databricks → AIDP migration.

The exact failure this addresses, observed during Navi's 50-job pilot
(precursor to a 2,500-job production cutover):

```
Caused by: com.oracle.bmc.model.BmcException: (-1, null, false)
  CircuitBreaker is OPEN and all the requests sent in a window of
  30 seconds will be rejected..
URL ... https://objectstorage.ap-mumbai-1.oraclecloud.com/n/bmhoofc0wv5e/
        b/oci-ntl-datascience-feature-bucket/o/...part-00179-...parquet
Errors which opened the CircuitBreaker:
  ErrorCode - 429 (x5)
```

---

## What's new in v0.5.0

| Component | File | Purpose |
|---|---|---|
| `apply_object_storage_hardening()` | `aidp_compat/oci_throttle.py` | Tunes the OCI Java SDK CircuitBreaker + retry chain so transient 429 bursts do NOT cascade to a 30-second job stall. Three profiles: `conservative` / `balanced` / `aggressive`. |
| `tune_for_parallel_migration()` | `aidp_compat/oci_throttle.py` | Picks the right profile based on the wave size of parallel migrations. |
| `BucketRouter` | `aidp_compat/bucket_shard.py` | Deterministic hash-based sharding across N OCI buckets. Required for 2,500-job scale — single-bucket request budgets cannot absorb that load. |
| `safe_write_parquet_coalesced()` | `aidp_compat/safe_io.py` | Coalesces before write to ~256MB target file size. Eliminates the 100s-of-tiny-files write storm that triggers 429s. |
| `safe_save_as_table_coalesced()` | `aidp_compat/safe_io.py` | Same, but routes through `saveAsTable` so the catalog is updated. |
| `ThrottleCoordinator` | `scripts/throttle_coordinator.py` | Cross-process file-backed token bucket. Caps the number of parallel migration processes hitting the cluster simultaneously. Adaptive: shrinks budget on observed CB events. |
| `migration_429_detector.detect()` | `scripts/migration_429_detector.py` | Recognises CB/429 patterns in cell output. Wired into the validator's verify loop so transient 429s retry without burning Opus fix attempts. |

---

## Three layers of protection

```
┌─────────────────────────────────────────────────────────────────────┐
│ Layer 3: Host-level concurrency cap (ThrottleCoordinator)           │
│   How many migration PROCESSES can run at once on a host            │
│   Default budget = 48. Adaptive shrinks on CB events.               │
└─────────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│ Layer 2: Per-job Spark + OCI client tuning (apply_object_storage_   │
│          hardening + BucketRouter + safe_*_coalesced)               │
│   Reshapes the I/O pattern: bigger files, sharded buckets,          │
│   tolerant CB so transient 429s don't cascade.                      │
└─────────────────────────────────────────────────────────────────────┘
                                  │
                                  ▼
┌─────────────────────────────────────────────────────────────────────┐
│ Layer 1: Cell-level retry (migration_429_detector + verify loop)    │
│   When a Spark cell fails with CB/429, sleep past the open-state    │
│   window and retry the SAME code -- don't burn Opus on a transient. │
└─────────────────────────────────────────────────────────────────────┘
```

---

## Setup

### 1. Inject Spark hardening at notebook startup

Add to the bootstrap of every migrated notebook (the validator's
`bootstrap` cell or the cluster init script):

```python
from aidp_compat import tune_for_parallel_migration
# Pass the WAVE size, not the total job count.
# 2,500 jobs in waves of 48 -> pass 48.
tune_for_parallel_migration(spark, concurrent_jobs=48)
```

This applies (for the `balanced` profile):

| Spark conf | Value | Effect |
|---|---|---|
| `spark.hadoop.fs.oci.client.circuitBreaker.failureRateThreshold` | 90 | CB only opens when ≥90% of calls in a 200-call window fail |
| `spark.hadoop.fs.oci.client.circuitBreaker.waitDurationInOpenStateInSeconds` | 10 | Down from default 30s |
| `spark.hadoop.fs.oci.client.retry.maxAttempts` | 8 | Up from default; absorbs 429 bursts in retries |
| `spark.hadoop.fs.oci.client.multipart.numthreads` | 4 | Caps concurrent multipart PUTs per executor |
| `spark.sql.adaptive.coalescePartitions.enabled` | true | Fewer output files |

### 2. Replace small-file writes with coalesced helpers

```python
# BEFORE (small-file storm; ~180 part files per partition)
df.write.partitionBy("decision_date").parquet("oci://feature-bucket@ns/...")

# AFTER (~8 part files per partition, ~256MB each)
from aidp_compat import safe_write_parquet_coalesced
safe_write_parquet_coalesced(
    df,
    "oci://feature-bucket@ns/...",
    mode="append",
    partition_by=["decision_date"],
    target_file_mb=256,
)
```

### 3. Shard target buckets for production scale

For the 2,500-job cutover, single-bucket budgets are insufficient even
with hardening. Provision a pool of buckets and route writes:

```python
from aidp_compat import BucketRouter

router = BucketRouter(
    prefix="navi-mig",
    num_shards=16,
    namespace="bmhoofc0wv5e",
)

# Provision buckets once (operator step):
for bucket in router.all_buckets():
    print(bucket)  # navi-mig-00 .. navi-mig-15
# -> oci os bucket create --name $bucket --compartment-id ...

# Route writes deterministically by job:
target_uri = router.route_uri(
    "oci://navi-mig@bmhoofc0wv5e/feature_store/app_v162/...",
    shard_key=os.environ["AIDP_JOB_NAME"],
)
df.write.parquet(target_uri)
```

Sizing: divide your sustained PUT/sec target by the per-bucket budget
you negotiated with the OCI account team. For 2,500 jobs, 8–16 buckets
is the typical starting point.

### 4. Cap parallel migration processes on the host

```bash
# In your launcher (e.g. extension to run_migration.sh):
export AIDP_THROTTLE_BUDGET=48

for job in $(cat job_list.txt); do
    ./run_migration.sh --jobs $job &
done
wait
```

Inside the validator, the `ThrottleCoordinator` (lazily constructed in
`job_migrate.py`) gates each Spark cell that hits Object Storage by
recording CB events and adaptively shrinking the budget.

To inspect or reset:

```bash
python3 scripts/throttle_coordinator.py show
python3 scripts/throttle_coordinator.py reset --budget 48
```

---

## Profiles cheat sheet

| Profile | When to use | CB failure threshold | CB open-state | Retry attempts |
|---|---|---:|---:|---:|
| `conservative` | ≤ 8 concurrent migrations, single-tenancy testing | 80% | 20s | 5 |
| `balanced` (default) | 9–200 concurrent — most pilots | 90% | 10s | 8 |
| `aggressive` | > 200 concurrent — Navi production cutover | 95% | 5s | 12 |

---

## Operations runbook

### During a wave: the 429 storm

If you observe `CircuitBreaker is OPEN` in cluster logs:

1. **Check the coordinator**:
   ```bash
   python3 scripts/throttle_coordinator.py show
   ```
   `cb_events_in_window` ≥ 3 means adaptive shrink already triggered.

2. **Identify hot bucket(s)** — grep the cluster logs:
   ```bash
   grep -oE 'b/[^/]+/o/' /tmp/sigmoid.log | sort | uniq -c | sort -rn
   ```

3. **Drain a wave** — stop launching new jobs until in-flight count
   drops to ~25% of budget. The coordinator's adaptive shrink does this
   automatically; manual stop is only needed if shrink is disabled.

4. **Increase shard count** if a single bucket dominates the hit list.
   `BucketRouter(num_shards=N+8)` and re-run.

### Pre-cutover capacity-request package

Take this to the OCI account team **before** scaling past 200 concurrent:

| Metric | Where to capture | Goal value for 2,500 jobs (16 shards) |
|---|---|---:|
| Sustained `PutObject` ops/sec, peak | OCI Console → Object Storage → bucket → metrics | ~ N × 100/sec/bucket |
| `HeadObject` ops/sec | Same | < 200/sec/bucket |
| 429 rate | Cluster logs `migration_429_detector.summarize_events()` | < 0.1% |
| Bucket count | `BucketRouter.all_buckets()` | 8–16 |
| Wave size × waves | run scheduler config | 48 × ~52 |

---

## Tests

All new modules have pytest coverage:

```bash
python -m pytest tests/test_oci_throttle.py \
                  tests/test_bucket_shard.py \
                  tests/test_429_detector.py \
                  tests/test_throttle_coordinator.py \
                  tests/test_safe_io_coalesce.py -v
```

62 tests total. None require Spark or a live OCI tenancy.

---

## Compatibility

- All new modules are import-safe in non-Spark environments.
- The detector + coordinator hooks in `job_migrate.py` are wrapped in
  `try/except ImportError`, so a partial deploy (new `job_migrate.py`,
  old `scripts/`) degrades gracefully to the previous behaviour.
- The new `safe_*_coalesced` helpers are additive — existing calls to
  `safe_write_parquet` / `safe_save_as_table` still work unchanged.
