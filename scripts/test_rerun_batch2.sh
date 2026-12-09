#!/usr/bin/env bash
# Acceptance test 3: run Batch 2 again and compare the KPI snapshot before and after.
# Options: --engine airflow|direct (default airflow), --mock, --evidence DIR, --step-timeout SECONDS.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
exec python -m retail.ops.acceptance rerun "$@"
