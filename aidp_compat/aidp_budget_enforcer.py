#!/usr/bin/env python3
"""
AIDP Per-Owner Budget Enforcer
==============================
Owner cost observability + hard budget enforcement for an AIDP workspace.

Concept (prepaid/allowance model): every owner has a budget cap (e.g. $20,000),
either resetting each calendar month ("monthly") or a fixed depleting allowance
("total"). Spend accrues per owner; when an owner crosses their cap the enforcer
HARD-ENFORCES — it pauses that owner's job schedules and stops the clusters they
created so spend cannot overrun.

Cost model (official AIDP Units mapping, shape-aware): each cluster node is
billed by its OWN shape family — AMD 67 / ARM 27 / Intel 87 units per OCPU/hr,
memory 3 units/GB, NVIDIA GPU 4110 units/GPU/hr. Run cost = units_hr *
runtime_hrs * price_per_unit_hr, attributed to the launcher (createdByName).
All of this logic lives in aidp_compat/budget.py and is shared with the
observability + enforcer notebooks; this CLI is a thin wrapper over it.

History: appends a dated snapshot per run to a /Workspace JSON file so month-on-
month and "total" period tracking survive across runs.

SAFETY: this performs LIVE destructive actions (pause schedules, stop clusters)
for over-budget owners when enforce=true in the budget config. Pass --dry-run to
log intended actions without executing them.

Usage:
    python3 scripts/aidp_budget_enforcer.py                 # live enforce
    python3 scripts/aidp_budget_enforcer.py --dry-run       # report only
    python3 scripts/aidp_budget_enforcer.py --config reports/aidp_budgets.json
"""

import argparse
import json
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
from aidp_compat import budget as B

DEFAULT_CONFIG = "reports/aidp_budgets.json"
# Snapshot history file. On AIDP nodes this is a /Workspace path; off-cluster
# override with AIDP_BUDGET_HISTORY env var to a local path for testing.
HISTORY_PATH = os.environ.get(
    "AIDP_BUDGET_HISTORY", "/Workspace/testing/Siva/aidp_budget_history.json")


def main():
    ap = argparse.ArgumentParser(description="AIDP per-owner budget enforcer")
    ap.add_argument("--config", default=DEFAULT_CONFIG)
    ap.add_argument("--dry-run", action="store_true", help="report only; no pause/stop")
    args = ap.parse_args()

    with open(args.config) as f:
        cfg = json.load(f)

    signer = B.make_signer()
    base = B.base_url()
    model = B.CostModel(signer, base,
                        units_per_ocpu=cfg.get("units_per_ocpu", 67),
                        units_per_gb=cfg.get("units_per_gb", 3),
                        worker_count=cfg.get("worker_count", "max"),
                        price_per_unit_hr=cfg.get("price_per_unit_hr", 0.001))

    jobs, rows, newest = B.collect_spend(signer, base, model)
    report = B.evaluate(rows, cfg, newest)

    # LIVE (or dry-run) enforcement for over-budget owners.
    for r in report:
        r["actions"] = []
        if r["status"] == "OVER" and r["enforce"]:
            r["actions"] = B.enforce_owner(signer, base, r["owner"], jobs, args.dry_run)
        r["enforced"] = bool(r["actions"])

    # Persist a snapshot for MoM history (without per-run actions).
    B.save_snapshot(HISTORY_PATH,
                    [{k: v for k, v in r.items() if k != "actions"} for r in report],
                    newest)

    # Print summary.
    mode = "DRY-RUN" if args.dry_run else "LIVE-ENFORCE"
    cur_month = report[0]["month"] if report else None
    print(f"=== AIDP Budget Enforcer [{mode}]  month={cur_month}  history={HISTORY_PATH} ===")
    print(f"{'owner':<38}{'period':<9}{'spent':>12}{'cap':>12}{'pct':>7}  status")
    for r in report:
        flag = "  <-- ENFORCED" if r["enforced"] else ""
        print(f"{r['owner'][:36]:<38}{r['period']:<9}{r['spent_usd']:>12.2f}"
              f"{r['cap_usd']:>12.2f}{r['pct']:>6.1f}%  {r['status']}{flag}")
        for kind, name, result in r["actions"]:
            print(f"    {kind} {name}: {result}")

    return report


if __name__ == "__main__":
    main()
