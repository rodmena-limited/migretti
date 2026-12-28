import os
import subprocess
import sys

import pytest

from migretti.config import load_config
from migretti.environment import load_env_file, loaded_elsewhere


@pytest.fixture
def project(tmp_path, monkeypatch):
    saved = dict(os.environ)
    for name in list(os.environ):
        if name.startswith(("MG_", "PG")):
            del os.environ[name]
    (tmp_path / ".git").mkdir()
    (tmp_path / "inner").mkdir()
    monkeypatch.chdir(tmp_path)
    yield tmp_path
    os.environ.clear()
    os.environ.update(saved)


def conninfo():
    return load_config()["database"]["conninfo"]


def test_file_with_nul_character_is_not_loaded_in_part(project):
    path = project / ".env"
    path.write_bytes(b"MG_DB_HOST=first\nX=a\x00b\n")
    assert load_env_file() == [str(path)]
    assert "MG_DB_HOST" not in os.environ


def test_changed_file_counts_after_its_variables_are_removed(project, monkeypatch):
    path = project / ".env"
    path.write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    assert conninfo() == "postgresql://h1/d"
    path.write_text("MG_DATABASE_URL=postgresql://h2/d\n")
    assert conninfo() == "postgresql://h1/d"
    del os.environ["MG_DATABASE_URL"]
    assert conninfo() == "postgresql://h2/d"
    monkeypatch.chdir(project / "inner")
    assert conninfo() == "postgresql://h2/d"


def test_corrected_file_ends_the_refusal(project, monkeypatch):
    (project / ".env").write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    inner = project / "inner" / ".env"
    inner.write_text("MG_DATABASE_URL=postgresql://h2/d\n")
    conninfo()
    monkeypatch.chdir(project / "inner")
    with pytest.raises(RuntimeError, match="was loaded from"):
        conninfo()
    inner.write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    assert conninfo() == "postgresql://h1/d"


def test_project_without_a_database_uses_the_loaded_parts(project, monkeypatch):
    (project / ".env").write_text("MG_DB_HOST=h1\nMG_DB_NAME=d\nMG_DB_PORT=1\n")
    (project / "inner" / ".git").mkdir()
    (project / "inner" / ".env").write_text("MG_DB_PORT=2\n")
    load_config()
    assert loaded_elsewhere() == {}
    monkeypatch.chdir(project / "inner")
    assert load_config()["database"] == {"host": "h1", "dbname": "d", "port": "1"}
    assert set(loaded_elsewhere()) == {"MG_DB_HOST", "MG_DB_NAME", "MG_DB_PORT"}


def test_hooks_can_be_imported_without_libpq():
    code = "import sys; sys.modules['psycopg'] = None; from migretti.hooks import execute_hook"
    subprocess.run([sys.executable, "-c", code], check=True)
