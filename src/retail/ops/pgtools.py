"""Checks for the PostgreSQL command-line tools used by the operational scripts."""

import re
import subprocess


def client_version(tool: str) -> str:
    """Return the version line of a client tool, for example ``pg_dump (PostgreSQL) 16.4``."""
    try:
        result = subprocess.run([tool, "--version"], stdout=subprocess.PIPE, text=True, check=True)
    except FileNotFoundError:
        raise RuntimeError(f"{tool} is not on PATH; install the PostgreSQL client tools in this environment") from None
    return result.stdout.strip()


def drop_database(name: str) -> str | None:
    """Drop a database if it exists. Returns None once it is gone, else what dropdb reported.

    A plain DROP DATABASE ends an autovacuum worker on the database itself and waits up to 5 s
    for other sessions. WITH (FORCE) also ends the sessions of this role, but it first checks
    that it may end every process on the database, and a role without pg_signal_backend may not
    end an autovacuum worker, which a freshly restored database attracts. So the plain form
    goes first, and the forced one only when sessions are left.
    """
    reports = []
    for command in (["dropdb", "--if-exists", name], ["dropdb", "--if-exists", "--force", name]):
        result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                encoding="utf-8", errors="replace")
        if result.returncode == 0:
            return None
        reports.append(f"$ {' '.join(command)}\n{result.stdout}")
    return "".join(reports)


def require_matching_clients(conn, tools: tuple[str, ...]) -> dict[str, str]:
    """Stop early when a client tool has another major version than the server.

    An older pg_dump refuses a newer server, and a newer pg_restore sends settings that an
    older server rejects, which aborts a restore that uses --exit-on-error.
    """
    server = int(conn.execute("SHOW server_version_num").fetchone()[0]) // 10000
    versions = {}
    for tool in tools:
        versions[tool] = client_version(tool)
        found = re.search(r"\(PostgreSQL\)\s+(\d+)", versions[tool])
        if not found or int(found.group(1)) != server:
            raise RuntimeError(
                f"{versions[tool]!r} does not match the PostgreSQL {server} server; "
                f"install the version {server} client tools (postgresql-client-{server}) where this script runs"
            )
    return versions
