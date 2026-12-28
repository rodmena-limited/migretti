import io
import os
import signal
import subprocess
import sys
import threading
import time

import pytest
from dotenv import load_dotenv

from migretti import environment
from migretti.config import load_config, load_hooks
from migretti.environment import load_env_file, loaded_elsewhere


@pytest.fixture
def project(tmp_path, monkeypatch):
    saved = dict(os.environ)
    for name in list(os.environ):
        if name.startswith(("MG_", "PG", "PYTHON_DOTENV")):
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


def test_nul_character_in_a_value_that_is_set_already_does_no_harm(project, monkeypatch):
    monkeypatch.setenv("SECRET", "from the process")
    (project / ".env").write_bytes(b"SECRET=a\x00b\nMG_DB_HOST=h1\n")
    assert load_env_file() == []
    assert (os.environ["SECRET"], os.environ["MG_DB_HOST"]) == ("from the process", "h1")


def test_nul_character_in_a_comment_does_no_harm(project):
    (project / ".env").write_bytes(b"# a\x00b\nMG_DATABASE_URL=postgresql://h1/d\n")
    assert conninfo() == "postgresql://h1/d"


@pytest.mark.parametrize("known", [True, False])
def test_switch_of_python_dotenv(project, monkeypatch, known):
    def load(stream):
        if known and os.environ.get("PYTHON_DOTENV_DISABLED"):
            return False
        return load_dotenv(stream=stream)

    def load_without_switch(stream):
        with monkeypatch.context() as patch:
            patch.delenv("PYTHON_DOTENV_DISABLED", raising=False)
            return load_dotenv(stream=stream)

    monkeypatch.setattr(environment, "load_dotenv", load if known else load_without_switch)
    (project / ".env").write_bytes(b"# caf\xe9\nMG_DB_HOST=h1\n")
    assert load_env_file() == [str(project / ".env")]
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    assert load_env_file() == ([] if known else [str(project / ".env")])
    (project / ".env").write_text("MG_DB_HOST=h1\n")
    assert load_env_file() == []
    assert os.environ.get("MG_DB_HOST") == (None if known else "h1")


def test_switch_of_the_installed_python_dotenv(project, monkeypatch):
    monkeypatch.setenv("PYTHON_DOTENV_DISABLED", "1")
    load_dotenv(stream=io.StringIO("LOADED_BY_PYTHON_DOTENV=1"))
    loads = os.environ.pop("LOADED_BY_PYTHON_DOTENV", None) == "1"
    (project / ".env").write_text("MG_DB_HOST=h1\n")
    load_env_file()
    assert os.environ.pop("MG_DB_HOST", None) == ("h1" if loads else None)


def test_switched_off_search_does_not_name_a_file(project, monkeypatch, caplog):
    package = project / ".venv/lib/python3/site-packages/migretti"
    package.mkdir(parents=True)
    monkeypatch.setattr(environment, "__file__", str(package / "environment.py"))
    monkeypatch.setattr(environment, "_is_disabled", lambda environ: True)
    (project / ".env").write_text("MG_DB_HOST=h1\n")
    assert load_env_file() == []
    assert caplog.text == ""


@pytest.mark.parametrize(
    "first, hook",
    [
        ("MG_DATABASE_URL=postgresql://u@h1/a\n", "${MG_DATABASE_URL}"),
        ("MG_ENV=staging\n", "${MG_ENV}"),
        ("PGPORT=1\n", "${PGPORT}"),
    ],
)
def test_reference_in_a_hook_does_not_select_the_database(project, first, hook):
    (project / ".env").write_text(first)
    (project / "mg.yaml").write_text(
        "database: {host: h2, dbname: b}\n"
        "envs: {staging: {database: {host: h3, dbname: s}}}\n"
        f'hooks: {{pre_apply: "echo {hook}"}}\n'
    )
    load_hooks()
    os.chdir(project / "inner")
    (project / "inner/mg.yaml").write_text((project / "mg.yaml").read_text())
    (project / "inner/.git").mkdir()
    for load in (load_config, load_hooks):
        with pytest.raises(RuntimeError, match="in another directory"):
            load()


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
    assert set(most) == {1}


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


@pytest.mark.parametrize(
    "first, database",
    [
        ("MG_DB_NAME=u1\n", "{host: h1, user: u1}"),
        ("PGPORT=5432\n", "{host: h1, dbname: b}"),
        ("SECRET=x\n", "{host: h1, dbname: b, password: '${SECRET}'}"),
    ],
)
def test_variable_that_changes_no_target_is_accepted(project, first, database):
    (project / ".env").write_text(first)
    load_config()
    os.chdir(project / "inner")
    (project / "inner/.git").mkdir()
    (project / "inner/mg.yaml").write_text(f"database: {database}\n")
    assert load_config()["database"]["host"] == "h1"


def test_order_of_repeated_names_counts(project):
    (project / ".env").write_text("MG_DB_HOST=h1\n")
    load_config()
    os.chdir(project / "inner")
    (project / "inner/.git").mkdir()
    (project / "inner/mg.yaml").write_text("database: {dbname: b}\n")
    (project / "inner/.env").write_text("V=h2\nMG_DB_HOST=${V}\nV=h1\n")
    with pytest.raises(RuntimeError, match="in another directory"):
        load_config()


def two_projects(project, first, second, config):
    for name, content in (("first", first), ("second", second)):
        (project / name / ".git").mkdir(parents=True)
        (project / name / ".env").write_text(content)
    (project / "second/mg.yaml").write_text(config)
    os.chdir(project / "first")
    load_env_file()
    os.chdir(project / "second")


@pytest.mark.parametrize(
    "default, dev, stops",
    [
        ("echo one", "echo two", True),
        ("echo one", "echo one", False),
        ("null", "''", False),
        ('"echo ${SHELL}"', '"echo ${SHELL}"', False),
    ],
)
def test_other_hook_command_stops_the_command_with_hooks(project, default, dev, stops):
    os.environ["SHELL"] = "/bin/sh"
    config = f"hooks: {{pre_apply: {default}}}\nenvs: {{dev: {{hooks: {{pre_apply: {dev}}}}}}}\n"
    two_projects(project, "MG_ENV=dev\n", "MG_DATABASE_URL=postgresql://u@h/b\n", config)
    assert conninfo() == "postgresql://u@h/b"
    if stops:
        with pytest.raises(RuntimeError, match="^MG_ENV was loaded from"):
            load_hooks()
    else:
        load_hooks()


@pytest.mark.parametrize("first", ["", "MG_DATABASE_URL=postgresql://u@h/a\n"])
@pytest.mark.parametrize("config", ["", "database: {host: h, dbname: c}\n"])
def test_switch_of_another_project(project, first, config):
    two_projects(
        project,
        f"PYTHON_DOTENV_DISABLED=1\n{first}",
        "MG_DATABASE_URL=postgresql://u@h/b\n",
        config,
    )
    if environment._is_disabled(os.environ):
        with pytest.raises(RuntimeError, match="in another directory"):
            load_config()
        os.environ.pop("MG_DATABASE_URL", None)
        with pytest.raises(RuntimeError, match="^PYTHON_DOTENV_DISABLED was loaded from"):
            load_config()
        del os.environ["PYTHON_DOTENV_DISABLED"]
        assert conninfo() == "postgresql://u@h/b"
    elif first:
        with pytest.raises(RuntimeError, match="^MG_DATABASE_URL was loaded from"):
            load_config()
    else:
        assert conninfo() == "postgresql://u@h/b"


def test_switch_in_a_nearer_file_hides_the_farther_one(project):
    (project / ".env").write_text("MG_DATABASE_URL=postgresql://u@h/a\n")
    load_config()
    (project / "inner/.env").write_text("PYTHON_DOTENV_DISABLED=1\n")
    (project / "inner/mg.yaml").write_text("database: {host: h, dbname: b}\n")
    os.chdir(project / "inner")
    load_env_file()
    if environment._is_disabled(os.environ):
        with pytest.raises(RuntimeError, match="in another directory"):
            load_config()
    else:
        assert conninfo() == "postgresql://u@h/a"


def test_switch_of_another_project_does_not_hide_the_production_question(project):
    config = "envs: {production: {}}\n"
    first = "PYTHON_DOTENV_DISABLED=1\nMG_DATABASE_URL=postgresql://u@h/a\n"
    two_projects(project, first, "MG_ENV=production\n", config)
    if environment._is_disabled(os.environ):
        with pytest.raises(RuntimeError, match="in another directory"):
            load_config()
    else:
        assert conninfo() == "postgresql://u@h/a"


def test_switch_of_another_project_does_not_hide_an_equal_value(project):
    config = "database: {user: '${V}', port: '2222'}\n"
    two_projects(project, "PYTHON_DOTENV_DISABLED=1\nV=d\n", "V=d\n", config)
    assert load_config()["database"] == {"user": "d", "port": 2222}


def test_switch_with_another_value_in_each_project(project):
    (project / ".env").write_text("PYTHON_DOTENV_DISABLED=0\nMG_DB_USER=a\n")
    load_config()
    (project / "inner/.env").write_text("PYTHON_DOTENV_DISABLED=1\n")
    (project / "inner/mg.yaml").write_text("database: {host: h, dbname: b}\n")
    os.chdir(project / "inner")
    with pytest.raises(RuntimeError, match="MG_DB_USER.* was loaded from"):
        load_config()
