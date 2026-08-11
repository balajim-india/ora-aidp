"""Concise live monitor for one managed BSRISK migration job run."""

from __future__ import annotations

import argparse
import json
import time

import requests

from create_bsrisk_runbook_job import (
    CONFIG,
    OciSigner,
    fetch_live_task_output,
    fetch_run_status,
)


TERMINAL = {"SUCCESS", "SUCCEEDED", "COMPLETED", "FAILED", "ERROR", "CANCELED", "CANCELLED"}


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("run_key")
    parser.add_argument("--interval", type=int, default=20)
    parser.add_argument("--max-polls", type=int, default=240)
    args = parser.parse_args()

    session = requests.Session()
    session.auth = OciSigner(CONFIG)
    previous = None
    for _ in range(args.max_polls):
        status = fetch_run_status(session, args.run_key)
        events = []
        live_error = None
        try:
            live = fetch_live_task_output(session, args.run_key)
            for notebook in live.get("notebooks") or []:
                events.extend(notebook.get("migration_events") or [])
        except Exception as exc:
            live_error = f"{type(exc).__name__}: {exc}"

        main_events = [event for event in events if not event.get("child")]
        child_events = [event for event in events if event.get("child")]
        latest_main = max(main_events, key=lambda event: event.get("cell", -1), default=None)
        signature = (
            status.get("status"),
            (latest_main or {}).get("cell"),
            (latest_main or {}).get("message"),
            len(child_events),
            live_error,
        )
        if signature != previous:
            print(json.dumps({
                "observed_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
                "run_status": status.get("status"),
                "task_runs": status.get("task_runs"),
                "latest_main_cell": latest_main,
                "child_cell_events": len(child_events),
                "live_error": live_error,
            }, default=str), flush=True)
            previous = signature

        if status.get("status") in TERMINAL:
            print("MONITOR_TERMINAL=" + str(status.get("status")), flush=True)
            return
        time.sleep(max(5, args.interval))
    print("MONITOR_TERMINAL=MAX_POLLS", flush=True)


if __name__ == "__main__":
    main()
