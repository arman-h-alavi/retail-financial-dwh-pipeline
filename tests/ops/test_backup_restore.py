from types import SimpleNamespace

import pytest

from retail.ops import backup_restore


@pytest.fixture
def dropdb(monkeypatch):
    """subprocess.run of dropdb; the test sets the exit code of each call in turn."""
    seen = SimpleNamespace(commands=[], codes=[0])

    def run(command, **options):
        seen.commands.append(command)
        code = seen.codes.pop(0) if len(seen.codes) > 1 else seen.codes[0]
        return SimpleNamespace(returncode=code, stdout=f"dropdb: error {len(seen.commands)}\n" if code else "")

    monkeypatch.setattr(backup_restore.subprocess, "run", run)
    return seen


PLAIN = ["dropdb", "--if-exists", "retail_restore"]
FORCED = ["dropdb", "--if-exists", "--force", "retail_restore"]


def test_the_restored_database_is_dropped_without_force_first(dropdb, capsys):
    # Without --force, DROP DATABASE ends an autovacuum worker itself; with it, a role without
    # pg_signal_backend is refused for that worker, and a freshly restored database attracts one.
    assert backup_restore._drop_restored(check=True) is True
    assert dropdb.commands == [PLAIN]
    assert capsys.readouterr().err == ""


def test_sessions_of_this_role_are_ended_with_force(dropdb, capsys):
    dropdb.codes = [1, 0]  # A session of retail_etl (a desktop tool, say) is still connected.
    assert backup_restore._drop_restored(check=True) is True
    assert dropdb.commands == [PLAIN, FORCED]
    assert capsys.readouterr().err == ""  # The first refusal does not matter any more.


def test_a_restored_database_that_cannot_be_dropped_stops_the_drill(dropdb, capsys):
    dropdb.codes = [1]  # A session of another role or of a superuser: this role cannot end it.
    with pytest.raises(RuntimeError, match="have a superuser run: dropdb --force retail_restore"):
        backup_restore._drop_restored(check=True)
    err = capsys.readouterr().err
    assert dropdb.commands == [PLAIN, FORCED]
    assert err.startswith("$ dropdb --if-exists retail_restore\ndropdb: error 1\n"
                          "$ dropdb --if-exists --force retail_restore\ndropdb: error 2\nCould not drop retail_restore")


def test_after_a_failure_a_database_that_cannot_be_dropped_is_only_reported(dropdb, capsys):
    dropdb.codes = [1]  # The error of the drill itself is the one that is raised.
    assert backup_restore._drop_restored(check=False) is False
    assert "close them, or have a superuser run: dropdb --force retail_restore" in capsys.readouterr().err
