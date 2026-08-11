#!/bin/bash
# run_migration.sh — start a migration job with caffeinate (prevents macOS sleep)
#
# Usage:
#   ./run_migration.sh                                          # run all jobs
#   ./run_migration.sh --jobs Sigmoid_Optimizer_Realtime        # specific job
#   ./run_migration.sh --jobs Sigmoid_Optimizer_Realtime \
#       --start-task Campaign_Ratio_Estimation_scratched_V2_Early  # resume from task
#
# Logs to /tmp/sigmoid.log (overwrite). Tail with: tail -f /tmp/sigmoid.log

set -e

LOG=/tmp/sigmoid.log

echo "Starting migration — logging to $LOG"
echo "PID will be printed below. Kill with: pkill -f job_migrate.py"
echo ""

caffeinate -i python3 -u scripts/job_migrate.py \
  --manifest reports/sigmoid_job_manifest.json \
  "$@" \
  > "$LOG" 2>&1 &

PID=$!
echo "PID: $PID"
echo "Tailing log (Ctrl+C to detach — job keeps running)..."
echo ""
sleep 3
tail -f "$LOG"
