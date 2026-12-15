#!/usr/bin/env bash
# Rerun every experiment from scratch: fresh timing table, fresh output files, no browser needed.
# Usage (from the project folder): bash run_all.sh      (takes about 6 to 8 minutes)
set -euo pipefail
cd "$(dirname "$0")"
PY=~/venvs/spark-lab/bin/python
rm -f results/timings.csv results/ui_report.txt results/exp*_output.txt results/exp*_stderr.log
for e in exp1_ui_baseline exp2_join_strategies exp3_partitions_aqe exp4_skew; do
  id=${e%%_*}
  echo "##### $e"
  $PY -u "$e.py" 2>"results/${id}_stderr.log" | tee "results/${id}_output.txt" \
    || { echo "FAILED: $e (last lines of results/${id}_stderr.log:)"; tail -8 "results/${id}_stderr.log"; exit 1; }
done
echo "##### all experiments finished: see results/timings.csv and results/ui_report.txt"