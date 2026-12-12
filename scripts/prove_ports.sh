#!/usr/bin/env bash
# Evidence that the DB port is not public. Output: docs/evidence/linux/ports.txt (run on the Docker host).
set -Eeuo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
out="${1:-docs/evidence/linux/ports.txt}"; mkdir -p "$(dirname "$out")"
{
  echo "# captured_at_utc=$(date -u +%FT%TZ)"
  echo; echo '$ docker compose ps'; docker compose ps
  echo; echo '$ docker compose port postgres 5432'; docker compose port postgres 5432
  echo; echo '$ listening sockets for 5432/8000/8080'
  if command -v ss >/dev/null; then ss -ltnp 2>/dev/null | grep -E ':(5432|8000|8080)\b' || true
  else netstat -an | grep -E '[.:](5432|8000|8080)\b.*LISTEN' || true; fi
  echo; echo '# expected: every line shows 127.0.0.1:<port>, never 0.0.0.0 or [::]'
  ip="$(hostname -I 2>/dev/null | awk '{print $1}' || true)"
  if [[ -n "${ip:-}" ]]; then
    echo; echo "\$ python socket test to the host LAN address $ip:5432 (must be refused)"
    python3 - "$ip" <<'PY' || true
import socket, sys
s = socket.socket(); s.settimeout(3)
try:
    s.connect((sys.argv[1], 5432)); print("OPEN  <-- PROBLEM: port is reachable on the LAN address")
except OSError as e:
    print("refused/unreachable (OK):", e)
PY
  fi
} 2>&1 | tee "$out"
