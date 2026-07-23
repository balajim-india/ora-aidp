"""
AIDP Per-Owner Budget Utility
=============================
Reusable cost-observability + budget-enforcement helpers for AIDP workspaces,
shared by the observability notebook (read-only reporting) and the enforcer
notebook (live pause/stop). Keeps the cost model and budget logic in one place.

Concept (prepaid/allowance model): each owner has a budget cap (e.g. $20,000),
either resetting per calendar month ("monthly") or a fixed depleting allowance
("total"). Spend accrues per owner; when an owner crosses their cap the enforcer
pauses that owner's job schedules and stops the clusters they created so spend
cannot overrun.

Cost model (official AIDP Units mapping):
    AMD   OCPU/hr = 67 units   (amd.* shapes)
    ARM   OCPU/hr = 27 units   (arm.* shapes)
    Intel OCPU/hr = 87 units   (intel.* shapes)
    Memory  GB/hr =  3 units   (all CPU families)
    NVIDIA GPU/hr = 4110 units (per GPU; CPU + memory + block already included)
  cluster_units_hr = driver_units + billed_workers * worker_units, where each
  node's units use its OWN shape family (read from driverShape / workerShape).
  Each run's cost = units_hr * runtime_hrs * price_per_unit_hr, attributed to
  the run launcher (jobRuns.createdByName).

Auth: pass in an OCI API-key signer + the workspace base URL (same pattern as
the rest of aidp_compat — never resource principal).
"""

import datetime
import json
import os

import requests as _http

DEFAULT_LAKE_OCID = ("ocid1.aidataplatform.oc1.ap-mumbai-1."
                     "amaaaaaas5b5t6qanr5tfj4wujrbtnrkn2vpynxcx36miewqn46veib5jptq")
DEFAULT_WORKSPACE_ID = "e186bf66-f1d4-4f2f-9523-7be9cd714982"
DEFAULT_REGION = "ap-mumbai-1"


# ─── Auth + base URL ────────────────────────────────────────────────
def make_signer(config_file=None, profile=None):
    """API-key signer from the OCI config file present on AIDP nodes."""
    import oci
    config_file = config_file or os.environ.get(
        "OCI_CONFIG_FILE", "/Workspace/sachin-connection-keys/Config")
    profile = profile or os.environ.get("OCI_CONFIG_PROFILE", "DEFAULT")
    cfg = oci.config.from_file(config_file, profile)
    return oci.signer.Signer(
        tenancy=cfg["tenancy"], user=cfg["user"], fingerprint=cfg["fingerprint"],
        private_key_file_location=cfg["key_file"],
        pass_phrase=oci.config.get_config_value_or_default(cfg, "pass_phrase"))


def base_url(lake_ocid=DEFAULT_LAKE_OCID, workspace_id=DEFAULT_WORKSPACE_ID,
             region=DEFAULT_REGION):
    return (f"https://aidp.{region}.oci.oraclecloud.com/20240831/"
            f"dataLakes/{lake_ocid}/workspaces/{workspace_id}")


# ─── REST helpers ───────────────────────────────────────────────────
def _get(signer, url, params=None):
    r = _http.get(url, auth=signer, params=params,
                  headers={"Accept": "application/json"}, timeout=60)
    if r.status_code != 200:
        raise RuntimeError(f"HTTP {r.status_code} {url}: {r.text[:200]}")
    return r


def paginate(signer, base, path, params=None):
    params = dict(params or {}); params.setdefault("limit", 25)
    page = None
    while True:
        if page:
            params["page"] = page
        r = _get(signer, f"{base}/{path}", params)
        for item in r.json().get("items", []):
            yield item
        page = r.headers.get("opc-next-page")
        if not page:
            break


def month_key(epoch_ms):
    """YYYY-MM (UTC) for a run start time in epoch-ms."""
    d = datetime.datetime.utcfromtimestamp((epoch_ms or 0) / 1000.0)
    return f"{d.year:04d}-{d.month:02d}"


# Official AIDP Units per OCPU by CPU shape family (memory always 3 units/GB).
OCPU_UNITS = {"amd": 67, "arm": 27, "intel": 87}
GPU_UNITS_PER_GPU = 4110          # NVIDIA GPU/hr; CPU + memory + block included
DEFAULT_OCPU_FAMILY = "amd"       # fallback when shape string is unrecognized


def _family(shape):
    """Map a shape string like 'amd.generic' / 'intel.gpu' to its unit family."""
    s = (shape or "").lower()
    for fam in OCPU_UNITS:
        if s.startswith(fam):
            return fam
    return DEFAULT_OCPU_FAMILY


def node_units_hr(shape, ocpus, gpus, mem_gb, units_per_gb):
    """Units/hr for a single node, using its own shape family.
       GPU shapes bill per GPU (CPU + memory already bundled in the GPU rate)."""
    if gpus and gpus > 0:
        return GPU_UNITS_PER_GPU * gpus
    return OCPU_UNITS.get(_family(shape), OCPU_UNITS[DEFAULT_OCPU_FAMILY]) * (ocpus or 0) \
        + units_per_gb * (mem_gb or 0)


# ─── Cost model ─────────────────────────────────────────────────────
class CostModel:
    """Shape-aware AIDP-units cost model. units_per_ocpu is kept for backward
    compatibility but is ignored when the cluster's shape family is known."""
    def __init__(self, signer, base, units_per_ocpu=67, units_per_gb=3,
                 worker_count="max", price_per_unit_hr=0.001):
        self.signer, self.base = signer, base
        self.u_ocpu, self.u_gb = units_per_ocpu, units_per_gb   # u_ocpu: legacy fallback only
        self.worker_count, self.price = worker_count, price_per_unit_hr
        self._shape = {}

    def _billed_workers(self, s):
        if self.worker_count == "min": return s["min"]
        if self.worker_count == "avg": return (s["min"] + s["max"]) / 2.0
        return s["max"]

    def cluster_units_hr(self, ckey):
        if ckey not in self._shape:
            if not ckey:
                self._shape[ckey] = None
            else:
                try:
                    c = _get(self.signer, f"{self.base}/clusters/{ckey}").json()
                    dc = c.get("driverConfig") or {}
                    drv = dc.get("driverShapeConfig") or {}
                    wc = c.get("workerConfig") or {}
                    wrk = wc.get("workerShapeConfig") or {}
                    self._shape[ckey] = {
                        "ds": dc.get("driverShape"), "ws": wc.get("workerShape"),
                        "do": drv.get("ocpus", 0) or 0, "dgpu": drv.get("gpus", 0) or 0,
                        "dg": drv.get("memoryInGBs", 0) or 0,
                        "wo": wrk.get("ocpus", 0) or 0, "wgpu": wrk.get("gpus", 0) or 0,
                        "wg": wrk.get("memoryInGBs", 0) or 0,
                        "min": wc.get("minWorkerCount", 0) or 0,
                        "max": wc.get("maxWorkerCount", 0) or 0}
                except RuntimeError:
                    self._shape[ckey] = None
        s = self._shape[ckey]
        if not s:
            return None
        n = self._billed_workers(s)
        u = (node_units_hr(s["ds"], s["do"], s["dgpu"], s["dg"], self.u_gb)
             + n * node_units_hr(s["ws"], s["wo"], s["wgpu"], s["wg"], self.u_gb))
        return u or None


# ─── Collect spend per owner / month ────────────────────────────────
def collect_spend(signer, base, model, max_runs=10000000):
    """Returns (jobs, rows, newest_ms). rows = per-run dicts:
       {owner, month, cost, job_key}. Runs with unknown cluster shape skipped."""
    jobs = {}
    for j in paginate(signer, base, "jobs"):
        jobs[j["key"]] = {"name": j.get("name"), "clusters": j.get("clusters", []) or [],
                          "owner": j.get("createdByName")}

    def job_units(jk):
        for ck in jobs.get(jk, {}).get("clusters", []):
            u = model.cluster_units_hr(ck)
            if u:
                return u
        return None

    rows, newest, seen = [], 0, 0
    for run in paginate(signer, base, "jobRuns"):
        end = run.get("endTime") or run.get("startTime") or 0
        newest = max(newest, end)
        seen += 1
        if seen > max_runs:
            break
        u = job_units(run.get("jobKey"))
        if not u:
            continue
        dur = run.get("executionDuration")
        if dur is None and run.get("startTime") and run.get("endTime"):
            dur = run["endTime"] - run["startTime"]
        hours = (dur or 0) / 3600_000.0
        rows.append({
            "owner": run.get("createdByName") or "(unknown)",
            "month": month_key(run.get("startTime") or end),
            "cost": u * hours * model.price,
            "job_key": run.get("jobKey")})
    return jobs, rows, newest


# ─── Budget evaluation ──────────────────────────────────────────────
def evaluate(rows, budget_cfg, newest_ms):
    """Compare per-owner spend to caps. Returns list of status dicts (no actions)."""
    default_b = budget_cfg.get("default",
                               {"cap_usd": 20000, "period": "monthly", "warn_pct": 80, "enforce": True})
    owner_b = budget_cfg.get("owners", {})
    cur_month = month_key(newest_ms) if newest_ms else None

    total, month = {}, {}
    for r in rows:
        total[r["owner"]] = total.get(r["owner"], 0.0) + r["cost"]
        if r["month"] == cur_month:
            month[r["owner"]] = month.get(r["owner"], 0.0) + r["cost"]

    report = []
    for owner in sorted(set(total) | set(owner_b)):
        b = owner_b.get(owner, default_b)
        period, cap = b.get("period", "monthly"), b.get("cap_usd", 20000)
        warn, enforce = b.get("warn_pct", 80), b.get("enforce", True)
        spent = month.get(owner, 0.0) if period == "monthly" else total.get(owner, 0.0)
        pct = (spent / cap * 100) if cap else 0
        status = "OVER" if spent >= cap else ("WARN" if pct >= warn else "OK")
        report.append({"owner": owner, "period": period, "month": cur_month,
                       "cap_usd": round(cap, 2), "spent_usd": round(spent, 2),
                       "pct": round(pct, 1), "status": status, "enforce": enforce})
    return report


# ─── Enforcement actions (LIVE writes) ──────────────────────────────
def pause_job(signer, base, job_key, dry_run=False):
    full = _get(signer, f"{base}/jobs/{job_key}").json()
    sched = full.get("schedule")
    if not sched or sched.get("pauseStatus") == "PAUSED":
        return "already-paused-or-no-schedule"
    if dry_run:
        return "WOULD-pause"
    sched["pauseStatus"] = "PAUSED"
    r = _http.put(f"{base}/jobs/{job_key}", auth=signer,
                  headers={"Content-Type": "application/json"},
                  json={**full, "schedule": sched}, timeout=60)
    return f"paused({r.status_code})"


def stop_cluster(signer, base, cluster_key, dry_run=False):
    c = _get(signer, f"{base}/clusters/{cluster_key}").json()
    if c.get("state") in ("STOPPED", "STOPPING"):
        return "already-stopped"
    if dry_run:
        return "WOULD-stop"
    r = _http.post(f"{base}/clusters/{cluster_key}/actions/stop", auth=signer,
                   headers={"Content-Type": "application/json"}, timeout=60)
    return f"stop({r.status_code})"


def enforce_owner(signer, base, owner, jobs, dry_run=False):
    """Pause schedules + stop clusters owned by an over-budget owner."""
    actions, clusters = [], set()
    for jk, j in jobs.items():
        if j.get("owner") == owner:
            actions.append(("job", j["name"] or jk, pause_job(signer, base, jk, dry_run)))
            clusters.update(j.get("clusters", []))
    for ck in clusters:
        if ck:
            actions.append(("cluster", ck, stop_cluster(signer, base, ck, dry_run)))
    return actions


# ─── History (/Workspace JSON) for month-on-month ───────────────────
def load_history(path):
    if os.path.exists(path):
        try:
            with open(path) as f:
                return json.load(f)
        except Exception:
            pass
    return {"snapshots": []}


def save_snapshot(path, report, newest_ms):
    hist = load_history(path)
    hist["snapshots"].append({"month": month_key(newest_ms) if newest_ms else None,
                              "newest_run_ms": newest_ms, "report": report})
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    with open(path, "w") as f:
        json.dump(hist, f, indent=2)
    return hist
