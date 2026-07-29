#!/usr/bin/env python3
"""
Discover AIDP's real OCPU -> memory limits by probing the create-cluster API
with deliberately INVALID bodies and parsing the 400 validation messages.

How it works (live-verified method, 2026-07-29):
  1. Probe ocpus=999 -> the 400 message lists the valid OCPU counts:
       "Invalid driverShapeConfig.ocpus.  Valid values are: [1, 2, 4, 8, 16, 32, 64]."
  2. For each valid OCPU count, probe memoryInGBs=17 (never a valid step)
     -> the 400 message lists the valid memory values for that OCPU count:
       "Invalid driverShapeConfig.memoryInGBs.  Valid values are: [32, 64, 128]."

Why this is safe: a create request that fails validation returns 400 and
creates nothing. If AIDP unexpectedly ACCEPTS a probe (2xx), the cluster it
created is deleted immediately and the boundary recorded instead.

Ambiguous-failure safety: create POSTs are not idempotent, and a lost
response (read timeout) does NOT prove the request failed — the server may
have accepted it. Three layers prevent duplicate/leaked probe clusters:
  1. every probe sends a stable ``opc-retry-token`` (the OCI-standard
     idempotency header; honored endpoints dedupe retried creates);
  2. every probe uses a UNIQUE display name, so after an ambiguous failure
     the workspace is listed for that exact name — found means the request
     WAS accepted (delete it, record the boundary, never re-send);
  3. every run starts by sweeping leftovers from previously crashed runs
     (prefix match on the probe name).

Output: the REGION-KEYED limits store consumed by cluster_shape_mapping.py.
Selection precedence: explicit --output > $AIDP_SHAPE_LIMITS_PATH >
config/aidp_shape_limits.<region>.json (region derived from --lake-ocid).
Regions never share a table. Merging is per-OCPU-key: a run that could not
(re)verify some OCPU counts keeps their previously verified lists instead of
erasing them.

Exit codes: 0 = everything verified; 1 = nothing discovered;
2 = PARTIAL (results saved, but some probes failed — listed on stdout).

Usage:
  python3 scripts/discover_shape_limits.py \
      --lake-ocid ocid1.datalake.oc1.... \
      --workspace-id <WORKSPACE_UUID> \
      [--shapes amd.generic,arm.generic,intel.generic] \
      [--oci-profile DEFAULT] [--aidp-base https://aidp.<region>.oci.oraclecloud.com/20240831] \
      [--dry-run]
"""
from __future__ import annotations

import argparse
import json
import sys
import time
import uuid
from pathlib import Path

import requests

sys.path.insert(0, str(Path(__file__).resolve().parent))
from aidp_executor import get_oci_signer, get_region_from_ocid  # noqa: E402
from cluster_shape_mapping import (  # noqa: E402
    GLOBAL_MEMORY_GB_MIN,
    ShapeMappingError,
    _limits_path,
    parse_limits_from_error,
    set_active_region,
    update_shape_limits,
)

# Common prefix (crashed-run sweeps match on it) + per-probe unique suffix
# (ambiguous POST failures reconcile by listing for THIS probe's exact name).
PROBE_NAME_PREFIX = "aidp_shape_probe_delete_me"
INVALID_OCPUS = 999   # never valid; 400 lists the valid OCPU counts
INVALID_MEM_GB = 17   # >= global floor but never a valid step; 400 lists valid memory


def _new_probe_name() -> str:
    return f"{PROBE_NAME_PREFIX}_{uuid.uuid4().hex[:8]}"


def build_create_body(shape: str, ocpus: int, memory_gb: int,
                      display_name: str) -> dict:
    cfg = {"ocpus": ocpus, "memoryInGBs": memory_gb, "gpus": 0}
    return {
        "type": "USER",
        "displayName": display_name,
        "driverConfig": {"driverShape": shape, "driverShapeConfig": cfg},
        "workerConfig": {"minWorkerCount": 1, "maxWorkerCount": 1,
                         "workerShape": shape, "workerShapeConfig": cfg},
        "clusterRuntimeConfig": {"sparkVersion": "3.5.0", "type": "SPARK",
                                 "initScripts": []},
        "autoTerminationMinutes": 15,
    }


# The expected outcome of every probe is a 400 carrying the limits. 429s and
# 5xx are transient (throttling, control-plane hiccups) — retried so a
# throttled probe doesn't read as "unverifiable" and poison the run.
PROBE_TRANSIENT_RETRIES = 3
PROBE_RETRY_BACKOFF_SEC = 2

# Synthetic status returned by probe() when an ambiguous POST failure was
# reconciled by name: the create WAS accepted (the uniquely-named cluster was
# found in the workspace) and has already been deleted. <300 so callers take
# their "accepted" branch; empty text tells them no cleanup is needed.
PROBE_ACCEPTED_RECONCILED = 299


def probe(session_args: dict, shape: str, ocpus: int, memory_gb: int) -> tuple:
    """POST an (expected-invalid) create body. Returns (status_code, text).

    Retry policy for a NON-idempotent POST:
      - 429 / 5xx responses and connect timeouts (request provably never
        sent) are transient -> retried up to PROBE_TRANSIENT_RETRIES times
        with linear backoff. A stable ``opc-retry-token`` is sent so
        endpoints honoring the OCI idempotency header dedupe retries anyway.
      - Any other RequestException (read timeout, mid-flight connection
        error) is AMBIGUOUS — the server may have accepted the create and
        the response (with the cluster key) was lost. Before retrying, the
        workspace is listed for this probe's unique name:
          * found  -> the value WAS accepted; the cluster is deleted and
            (PROBE_ACCEPTED_RECONCILED, "") returned — never re-sent;
          * absent -> the request never landed; retrying is safe;
          * listing failed / delete failed -> abort the sweep (no safe way
            to continue without risking one leaked cluster per probe).

    On exhausted retries returns the last (status, text) — status 0 means
    the request never got a response.
    """
    url = (f"{session_args['base']}/dataLakes/{session_args['lake']}"
           f"/workspaces/{session_args['ws']}/clusters")
    probe_name = _new_probe_name()
    retry_token = uuid.uuid4().hex  # stable across this probe's retries
    last_status, last_text = 0, "no response"
    for attempt in range(PROBE_TRANSIENT_RETRIES + 1):
        if attempt:
            time.sleep(PROBE_RETRY_BACKOFF_SEC * attempt)
        try:
            resp = requests.post(
                url,
                json=build_create_body(shape, ocpus, memory_gb, probe_name),
                auth=session_args["signer"],
                headers={"content-type": "application/json",
                         "opc-retry-token": retry_token},
                timeout=60,
            )
        except requests.exceptions.ConnectTimeout as exc:
            # Connection was never established -> request provably not sent.
            last_status, last_text = 0, f"connect timeout: {exc}"
            continue
        except requests.RequestException as exc:
            last_status, last_text = 0, f"connection error: {exc}"
            print(f"  ambiguous POST failure ({exc}) — reconciling probe "
                  f"'{probe_name}' by name before any retry ...")
            found = _find_clusters_by_name(session_args, exact=probe_name)
            if found is None:
                print(f"  !! could not list clusters to reconcile — no safe "
                      f"way to retry a create POST")
                _abort_leaked_probe(shape)
            if found:
                print(f"  probe '{probe_name}' WAS accepted (response lost) — "
                      f"deleting {len(found)} cluster(s)")
                for key in found:
                    if not _delete_cluster_with_retry(session_args, key):
                        _abort_leaked_probe(shape)
                return PROBE_ACCEPTED_RECONCILED, ""
            continue  # provably not created — safe to retry
        if resp.status_code == 429 or resp.status_code >= 500:
            last_status, last_text = resp.status_code, resp.text
            continue
        return resp.status_code, resp.text
    return last_status, last_text


# A freshly-created cluster sits in CREATING for ~5-6 minutes, during which
# AIDP rejects DELETE with 409 ("ongoing operation"). Deleting a probe cluster
# therefore REQUIRES retrying until the cluster settles (observed live:
# 12 consecutive 409s over ~6 min, then 204 once ACTIVE).
DELETE_RETRY_INTERVAL_SEC = 20
DELETE_RETRY_BUDGET_SEC = 900  # 15 min — comfortably above the observed window


def _confirm_cluster_gone(session_args: dict, key: str, deadline: float) -> bool:
    """Poll GET /clusters/{key} until it is confirmed absent (404) or in a
    deleted terminal state. Used after an asynchronous DELETE acceptance —
    per the AIDP API, HTTP 202 only means the deletion was QUEUED; it can
    still fail later, leaving the cluster billable."""
    url = (f"{session_args['base']}/dataLakes/{session_args['lake']}"
           f"/workspaces/{session_args['ws']}/clusters/{key}")
    while time.time() < deadline:
        try:
            resp = requests.get(url, auth=session_args["signer"], timeout=60)
        except requests.RequestException as exc:
            print(f"  polling probe cluster {key} failed transiently ({exc}); "
                  f"retrying in {DELETE_RETRY_INTERVAL_SEC}s ...")
            time.sleep(DELETE_RETRY_INTERVAL_SEC)
            continue
        if resp.status_code == 404:
            print(f"  probe cluster {key} confirmed gone (404)")
            return True
        if resp.status_code == 200:
            state = (resp.json().get("state")
                     or resp.json().get("lifecycleState") or "")
            if state.upper() in ("DELETED", "TERMINATED"):
                print(f"  probe cluster {key} confirmed gone (state={state})")
                return True
            print(f"  probe cluster {key} still {state or 'present'}; "
                  f"waiting {DELETE_RETRY_INTERVAL_SEC}s ...")
        time.sleep(DELETE_RETRY_INTERVAL_SEC)
    print(f"  !! async deletion of probe cluster {key} was NOT confirmed "
          f"within budget — delete/verify it manually")
    return False


def _delete_cluster_with_retry(session_args: dict, key: str) -> bool:
    """Delete one cluster, retrying until CONFIRMED gone or budget exhausted.

    Retries through the CREATING window (409s) AND through request
    exceptions — DELETE is idempotent, so a lost response is always safe to
    retry. HTTP 202 (async accepted) is NOT confirmation: the deletion is
    only queued, so it is followed by GET-polling until 404/DELETED. Returns
    True only when the cluster is confirmed deleted.
    """
    url = (f"{session_args['base']}/dataLakes/{session_args['lake']}"
           f"/workspaces/{session_args['ws']}/clusters/{key}")
    deadline = time.time() + DELETE_RETRY_BUDGET_SEC
    while True:
        try:
            resp = requests.delete(url, auth=session_args["signer"], timeout=60)
        except requests.RequestException as exc:
            if time.time() < deadline:
                print(f"  DELETE of probe cluster {key} failed transiently "
                      f"({exc}); retrying in {DELETE_RETRY_INTERVAL_SEC}s ...")
                time.sleep(DELETE_RETRY_INTERVAL_SEC)
                continue
            print(f"  !! could NOT delete probe cluster {key} "
                  f"(last DELETE raised: {exc}) — delete it manually")
            return False
        if resp.status_code in (204, 404):
            # Completed synchronously / already gone — confirmed.
            print(f"  cleaned up accidentally-created probe cluster {key}: "
                  f"HTTP {resp.status_code}")
            return True
        if resp.status_code in (200, 202):
            # Asynchronous acceptance — deletion is queued, not done.
            print(f"  DELETE of probe cluster {key} accepted asynchronously "
                  f"(HTTP {resp.status_code}); confirming ...")
            return _confirm_cluster_gone(session_args, key, deadline)
        if resp.status_code == 409 and time.time() < deadline:
            # Still CREATING — AIDP refuses deletes until it settles.
            print(f"  probe cluster {key} still provisioning (DELETE -> 409); "
                  f"retrying in {DELETE_RETRY_INTERVAL_SEC}s ...")
            time.sleep(DELETE_RETRY_INTERVAL_SEC)
            continue
        print(f"  !! could NOT delete probe cluster {key} "
              f"(last DELETE -> HTTP {resp.status_code}: {resp.text[:200]}) — "
              f"delete it manually")
        return False


def cleanup_probe_cluster(session_args: dict, response_text: str) -> bool:
    """If a probe was unexpectedly accepted, delete the cluster it created.

    Returns True only when the cluster is confirmed deleted — callers MUST
    abort further probing on False, otherwise a broken probe invariant (an
    "invalid" value that is actually valid in this region) would leak one
    billable cluster per probe.
    """
    try:
        parsed = json.loads(response_text)
        key = parsed.get("key") or parsed.get("id")
    except (ValueError, AttributeError):
        key = None
    if not key:
        print(f"  !! probe was ACCEPTED but no cluster key found in response — "
              f"delete '{PROBE_NAME_PREFIX}*' clusters manually")
        return False
    return _delete_cluster_with_retry(session_args, key)


def _find_clusters_by_name(session_args: dict, exact: str = None,
                           prefix: str = None):
    """List workspace clusters and return the keys whose displayName matches
    ``exact`` (or starts with ``prefix``). Follows opc-next-page pagination.

    Returns None when the listing itself failed — callers must treat that as
    UNKNOWN state (never as "no clusters"), because this function exists to
    decide whether a non-idempotent create can be safely retried.
    """
    url = (f"{session_args['base']}/dataLakes/{session_args['lake']}"
           f"/workspaces/{session_args['ws']}/clusters")
    keys, page = [], None
    while True:
        try:
            resp = requests.get(url, params={"page": page} if page else None,
                                auth=session_args["signer"], timeout=60)
        except requests.RequestException:
            return None
        if resp.status_code != 200:
            return None
        for c in resp.json().get("items", []) or []:
            name = c.get("displayName", "") or ""
            if (exact and name == exact) or (prefix and name.startswith(prefix)):
                key = c.get("key") or c.get("id")
                if key:
                    keys.append(key)
        page = resp.headers.get("opc-next-page")
        if not page:
            return keys


def sweep_leftover_probe_clusters(session_args: dict) -> None:
    """Delete probe clusters left behind by a previously crashed/killed run
    (prefix match). Runs once at startup, before any new probe is sent.
    Aborts (exit 1) if leftovers exist but cannot be deleted — starting a new
    sweep on top of unexplained probe clusters would only add to the leak.
    """
    keys = _find_clusters_by_name(session_args, prefix=PROBE_NAME_PREFIX)
    if keys is None:
        # Same policy as POST reconciliation: unknown state is never safe to
        # probe on top of — leftovers may exist and every new probe could add
        # to the leak.
        print("\nABORTING: could not list clusters to check for leftover "
              "probe clusters from previous runs. Fix listing access (or "
              "verify the workspace manually and re-run with "
              "--skip-leftover-sweep).")
        sys.exit(1)
    for key in keys:
        print(f"found leftover probe cluster {key} from a previous run — deleting")
        if not _delete_cluster_with_retry(session_args, key):
            print(f"\nABORTING: leftover probe cluster {key} could not be "
                  f"deleted. Clean up '{PROBE_NAME_PREFIX}*' clusters in the "
                  f"workspace, then re-run.")
            sys.exit(1)


def _abort_leaked_probe(shape: str) -> None:
    """Stop the sweep after a failed cleanup/reconciliation — continuing
    would create (and potentially leak) one more billable cluster per
    remaining probe."""
    print(f"\nABORTING sweep at shape '{shape}': a probe cluster could not be "
          f"deleted or reconciled. Clean up any '{PROBE_NAME_PREFIX}*' "
          f"clusters in the workspace, then re-run.")
    sys.exit(1)


def discover_shape(session_args: dict, shape: str) -> tuple:
    """Discover ocpus_valid + memory_by_ocpu for one shape.

    Returns ``(entry, failed_probes)``:
      - ``entry`` — dict with whatever was verified this run (may be {}).
      - ``failed_probes`` — list of probes that could NOT be verified
        ("ocpus-list" or an OCPU count). Non-empty means the run is PARTIAL:
        the caller must merge per-key (never replace) and exit non-zero so
        the operator knows some limits were not (re)verified. A shape that
        is simply "not supported" is NOT a failure.
    """
    status, text = probe(session_args, shape, INVALID_OCPUS, 32)
    if 200 <= status < 300:
        # text is empty when probe() already reconciled-and-deleted the
        # cluster after an ambiguous POST failure; otherwise we hold the
        # create response and must delete by its key.
        if text and not cleanup_probe_cluster(session_args, text):
            _abort_leaked_probe(shape)
        print(f"  !! ocpus={INVALID_OCPUS} was accepted?! cannot discover {shape}")
        return {}, ["ocpus-list"]
    if "not supported" in text:
        print(f"  shape '{shape}' not supported on this instance: {text[:150]}")
        return {}, []
    learned = parse_limits_from_error(text)
    ocpus_valid = learned.get("ocpus_valid")
    if not ocpus_valid:
        print(f"  could not parse valid OCPU list from "
              f"(HTTP {status}): {text[:250]}")
        return {}, ["ocpus-list"]
    print(f"  {shape} valid OCPUs: {ocpus_valid}")

    memory_by_ocpu: dict = {}
    failed_probes: list = []
    for oc in ocpus_valid:
        status, text = probe(session_args, shape, oc, INVALID_MEM_GB)
        if 200 <= status < 300:
            print(f"  !! {oc} OCPU / {INVALID_MEM_GB} GB unexpectedly accepted "
                  f"(so {INVALID_MEM_GB} is a valid step)")
            # Empty text = probe() already reconciled-and-deleted the cluster.
            if text and not cleanup_probe_cluster(session_args, text):
                _abort_leaked_probe(shape)
            failed_probes.append(oc)  # list for this count remains unverified
            continue
        learned = parse_limits_from_error(text, ocpus=oc)
        vals = learned.get("memory_valid_values")
        if vals:
            # Apply the schema-level global floor (the API's list can include
            # values it would reject anyway, e.g. 8 GB for 1 OCPU).
            effective = [v for v in vals if v >= GLOBAL_MEMORY_GB_MIN] or vals
            memory_by_ocpu[str(oc)] = effective
            note = "" if effective == vals else f"  (raw list {vals}, floor {GLOBAL_MEMORY_GB_MIN} applied)"
            print(f"  {shape} {oc:>2} OCPU -> {effective}{note}")
        else:
            print(f"  {shape} {oc:>2} OCPU -> unverified "
                  f"(HTTP {status}): {text[:200]}")
            failed_probes.append(oc)
        time.sleep(0.4)

    if not memory_by_ocpu:
        return {}, failed_probes or ["ocpus-list"]
    return {"ocpus_valid": ocpus_valid, "memory_by_ocpu": memory_by_ocpu}, failed_probes


def merge_shape_entry(limits: dict, shape: str, entry: dict) -> None:
    """Merge a discovery result into the limits table WITHOUT erasing
    previously verified per-OCPU memory lists that this run did not
    (re)verify. ``ocpus_valid`` is replaced wholesale (it comes from a single
    parsed message); ``memory_by_ocpu`` is merged key-by-key.
    """
    slot = limits.setdefault(shape, {})
    if "ocpus_valid" in entry:
        slot["ocpus_valid"] = entry["ocpus_valid"]
    if "memory_by_ocpu" in entry:
        slot.setdefault("memory_by_ocpu", {}).update(entry["memory_by_ocpu"])


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--lake-ocid", required=True)
    ap.add_argument("--workspace-id", required=True)
    ap.add_argument("--aidp-base", default=None,
                    help="Default: derived from the lake OCID region")
    ap.add_argument("--oci-profile", default="DEFAULT")
    ap.add_argument("--shapes", default="amd.generic,arm.generic,intel.generic",
                    help="Comma-separated shape names to probe")
    ap.add_argument("--output", default=None,
                    help="Limits file to write. Default resolution: "
                         "$AIDP_SHAPE_LIMITS_PATH if set, else the "
                         "region-keyed config/aidp_shape_limits.<region>.json "
                         "(region derived from --lake-ocid). Regions never "
                         "share a table.")
    ap.add_argument("--dry-run", action="store_true",
                    help="Print the probe plan without calling the API")
    ap.add_argument("--skip-leftover-sweep", action="store_true",
                    help="UNSAFE: skip the startup check for probe clusters "
                         "left by previous runs (use only after verifying "
                         "the workspace manually)")
    ap.add_argument("--replace-region", action="store_true",
                    help="Repurpose the output file for THIS run's region: "
                         "discards the existing table (which is labeled for "
                         "a different region) and starts fresh. Without this "
                         "flag, a region mismatch aborts.")
    args = ap.parse_args()

    region = get_region_from_ocid(args.lake_ocid)
    set_active_region(region)
    base = args.aidp_base or (
        f"https://aidp.{region}.oci.oraclecloud.com/20240831"
    )
    # None -> resolved through _limits_path(): explicit --output wins, then
    # $AIDP_SHAPE_LIMITS_PATH, then the REGION-KEYED default
    # (aidp_shape_limits.<region>.json; the committed legacy file serves the
    # region it is labeled for).
    output_path = Path(args.output) if args.output else None
    shapes = [s.strip() for s in args.shapes.split(",") if s.strip()]

    if args.dry_run:
        for shape in shapes:
            print(f"would probe: shape={shape} ocpus={INVALID_OCPUS} (get OCPU list), "
                  f"then memoryInGBs={INVALID_MEM_GB} per valid OCPU")
        return

    _, signer = get_oci_signer(args.oci_profile)
    session_args = {"base": base, "lake": args.lake_ocid,
                    "ws": args.workspace_id, "signer": signer}

    # Mop up probe clusters left by a previously crashed/killed run before
    # creating any new ones.
    if args.skip_leftover_sweep:
        print("WARNING: --skip-leftover-sweep given — NOT checking for probe "
              "clusters left by previous runs")
    else:
        sweep_leftover_probe_clusters(session_args)

    discovered: list = []
    failed_by_shape: dict = {}
    for shape in shapes:
        print(f"probing shape {shape} ...")
        entry, failed = discover_shape(session_args, shape)
        if entry:
            discovered.append((shape, entry))
        if failed:
            failed_by_shape[shape] = failed

    if not discovered:
        print("\nNothing discovered — inspect the raw error messages above.")
        sys.exit(1)

    # Single interprocess-safe transaction: re-reads the file under the lock
    # so values written by concurrent runs (or the exporters' self-heal)
    # during this sweep are preserved, then merges per-key and writes
    # atomically. A corrupt existing file raises instead of being clobbered.
    def _apply(limits: dict) -> None:
        for shape, entry in discovered:
            merge_shape_entry(limits, shape, entry)

    # Region guard (checked under the same lock, before anything changes):
    # merging this run's values into a table labeled for a DIFFERENT region
    # would produce a mixed-region table falsely relabeled as this region —
    # unverified shapes/OCPUs would keep the other region's values. Refuse,
    # unless --replace-region explicitly starts the file fresh.
    def _region_guard(current_meta: dict) -> None:
        existing = (current_meta or {}).get("region")
        if existing and existing != region:
            raise ShapeMappingError(
                f"limits file {_limits_path(output_path)} is labeled region "
                f"'{existing}' but this run targets '{region}'. Merging would "
                f"produce a mixed-region table. Use a per-region file "
                f"(AIDP_SHAPE_LIMITS_PATH or --output), or pass "
                f"--replace-region to DISCARD the '{existing}' table in this "
                f"file and start fresh for '{region}'.")

    # Provenance is only claimed for what this run actually proved.
    # Computed INSIDE the locked transaction (callable form) against the
    # file's current state, using the per-shape verification schema:
    #   _meta.verification[shape] = {"status": "verified"|"partial",
    #                                "date": ..., ["unverified_ocpus": [...]]}
    #   - a shape fully probed this run -> "verified";
    #   - a shape with failed probes -> "partial" + which probes failed;
    #   - the file-wide _meta.verified is stamped ONLY when, after the
    #     merge, EVERY stored shape has status "verified" — a subset run
    #     (e.g. --shapes amd.generic) never relabels retained shapes.
    today = time.strftime("%Y-%m-%d")
    shapes_probed_ok = {s for s, _ in discovered if s not in failed_by_shape}

    def _meta_updates(current_meta: dict, limits_after: dict) -> dict:
        out: dict = {"region": region}
        verification = {} if args.replace_region else dict(
            current_meta.get("verification") or {})
        for s in shapes_probed_ok:
            verification[s] = {"status": "verified", "date": today}
        for s, failed in failed_by_shape.items():
            verification[s] = {"status": "partial", "date": today,
                               "unverified_ocpus": [str(x) for x in failed]}
        out["verification"] = verification
        all_verified = all(
            (verification.get(s) or {}).get("status") == "verified"
            for s in limits_after)
        if limits_after and all_verified and not failed_by_shape:
            out["verified"] = today
        return out

    try:
        update_shape_limits(
            _apply, output_path,
            meta_updates=_meta_updates,
            # --replace-region IS the operator's answer to the mismatch, so
            # the guard is skipped and the table starts fresh instead.
            meta_guard=None if args.replace_region else _region_guard,
            replace=args.replace_region)
    except ShapeMappingError as exc:
        print(f"\nABORTING without writing: {exc}")
        sys.exit(1)
    print(f"\nWrote limits to {_limits_path(output_path)}")

    if failed_by_shape:
        print("\nPARTIAL RUN — the following probes could not be verified "
              "(previously verified values, if any, were KEPT, not erased):")
        for shape, failed in failed_by_shape.items():
            print(f"  {shape}: {failed}")
        print("Re-run to verify them (transient 429/5xx are retried "
              "automatically, but persistent failures need investigation).")
        sys.exit(2)


if __name__ == "__main__":
    main()
