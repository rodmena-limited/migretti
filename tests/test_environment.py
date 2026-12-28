import os
import signal
import subprocess
import sys
import threading
import time

import pytest

from migretti import environment
from migretti.config import load_config, load_hooks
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


def test_nul_character_in_a_comment_does_no_harm(project):
    (project / ".env").write_bytes(b"# a\x00b\nMG_DATABASE_URL=postgresql://h1/d\n")
    assert conninfo() == "postgresql://h1/d"


def test_switch_of_python_dotenv(project, monkeypatch):
    (project / ".env").write_bytes(b"# caf\xe9\nMG_DB_HOST=h1\n")
    assert load_env_file() == [str(project / ".env")]
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    assert load_env_file() == []
    (project / ".env").write_text("MG_DB_HOST=h1\n")
    assert load_env_file() == []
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


@pytest.mark.parametrize("correction", ["MG_DATABASE_URL=postgresql://h1/d\nX=1\n", "X=1\n"])
def test_corrected_file_ends_the_refusal(project, monkeypatch, correction):
    (project / ".env").write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    inner = project / "inner" / ".env"
    inner.write_text("MG_DATABASE_URL=postgresql://h2/d\nX=1\n")
    conninfo()
    monkeypatch.chdir(project / "inner")
    with pytest.raises(RuntimeError, match="was loaded from"):
        conninfo()
    inner.write_text(correction)
    assert conninfo() == "postgresql://h1/d"


def test_rewritten_file_keeps_the_values_in_use(project, monkeypatch):
    (project / ".env").write_text("A=1\n")
    (project / "inner" / ".git").mkdir()
    inner = project / "inner" / ".env"
    inner.write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    load_config()
    monkeypatch.chdir(project / "inner")
    assert conninfo() == "postgresql://h1/d"
    inner.write_text("MG_DATABASE_URL=postgresql://h2/d\nB=1\n")
    assert conninfo() == "postgresql://h1/d"
    assert conninfo() == "postgresql://h1/d"
    assert os.environ["B"] == "1"


def test_removed_file_of_the_repository_still_counts(project, monkeypatch):
    (project / ".env").write_text("MG_DATABASE_URL=postgresql://h1/d\n")
    (project / "inner" / "mg.yaml").write_text("database:\n  conninfo: postgresql://h2/d\n")
    conninfo()
    monkeypatch.chdir(project / "inner")
    assert conninfo() == "postgresql://h1/d"
    (project / ".env").unlink()
    assert conninfo() == "postgresql://h1/d"
    del os.environ["MG_DATABASE_URL"]
    assert conninfo() == "postgresql://h2/d"


def test_hook_variables_count_only_for_hooks(project, monkeypatch):
    (project / ".env").write_text("MG_DATABASE_URL=postgresql://h1/d\nTOKEN=a\n")
    (project / "inner" / ".env").write_text("TOKEN=b\n")
    (project / "inner" / "mg.yaml").write_text("hooks:\n  pre_apply: notify ${TOKEN}\n")
    load_config()
    monkeypatch.chdir(project / "inner")
    assert conninfo() == "postgresql://h1/d"
    with pytest.raises(RuntimeError, match="TOKEN was loaded from"):
        load_hooks()


def test_threads_load_one_after_the_other(project, monkeypatch):
    (project / ".env").write_text("X=1\n")
    active, most = [], []

    def slow_load(**options):
        active.append(1)
        most.append(len(active))
        time.sleep(0.05)
        active.pop()

    monkeypatch.setattr(environment, "load_dotenv", slow_load)
    threads = [threading.Thread(target=load_env_file) for _ in range(4)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    assert most == [1, 1, 1, 1]


@pytest.mark.skipif(not hasattr(os, "fork"), reason="needs fork")
@pytest.mark.filterwarnings("ignore::DeprecationWarning")
def test_child_process_does_not_wait_for_a_thread_of_its_parent(project):
    held, release = threading.Event(), threading.Event()

    def hold():
        with environment._lock:
            held.set()
            release.wait(10)

    thread = threading.Thread(target=hold)
    thread.start()
    held.wait(10)
    child = os.fork()
    if child == 0:
        code = 1
        try:
            signal.alarm(5)
            load_env_file()
            code = 0
        finally:
            os._exit(code)
    status = os.waitpid(child, 0)[1]
    release.set()
    thread.join()
    assert status == 0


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
