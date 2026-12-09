#!/usr/bin/env bash
# Backup/restore drill: pg_dump -Fc of retail_dev, restore into the temporary database
# retail_restore, compare table counts and the KPI snapshot, drop retail_restore.
# Options: --mock, --evidence DIR, --replace-existing.
set -euo pipefail
cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.."
exec python -m retail.ops.backup_restore "$@"
