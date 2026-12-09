#!/usr/bin/env bash
# Acceptance test 6: fail the transform of Batch 2 inside its transaction, prove the rollback,
# recover with a backfill and compare the result with a healthy run. Starts from an EMPTY,
# freshly initialised dataset database, which it drops and recreates from its own dump.
# Options: --engine airflow|direct (default airflow), --mock, --evidence DIR, --step-timeout SECONDS.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
exec python -m retail.ops.acceptance interrupt "$@"
