#!/usr/bin/env bash
# CI gate: no big files, no data files, no .env / secrets, no .pyc in Git.
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
MAX_KB="${MAX_FILE_KB:-5120}"
bad=0
fail() { echo "HYGIENE: $*" >&2; bad=1; }

while IFS= read -r f; do
  [[ -f "$f" ]] || continue
  kb=$(( ($(wc -c < "$f") + 1023) / 1024 ))
  (( kb > MAX_KB )) && fail "$f is ${kb} KB (limit ${MAX_KB} KB)"
  case "$f" in
    *.gz|*.parquet|*.dump|*.pyc|*.zip|*.sql.gz) fail "$f: data/binary file must not be committed" ;;
  esac
  case "$(basename "$f")" in
    .env|.env.*) [[ "$f" == *.example ]] || fail "$f: environment file must not be committed" ;;
    20-secret.yaml) fail "$f: Kubernetes secret must not be committed" ;;
  esac
done < <(git ls-files)

# private keys and well-known token formats (docs/evidence and this script are excluded)
if git grep -nIE -e '-----BEGIN [A-Z ]*PRIVATE KEY-----' -e 'AKIA[0-9A-Z]{16}' -e 'ghp_[A-Za-z0-9]{36}' \
     -- . ':!scripts/check_repo_hygiene.sh' ':!docs/evidence' >/tmp/hygiene_secrets.txt 2>/dev/null; then
  fail "possible secret:"; cat /tmp/hygiene_secrets.txt >&2
fi
if (( bad )); then exit 1; fi
echo "hygiene OK"
