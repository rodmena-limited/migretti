import os

import pytest

from migretti.config import load_config, load_hooks


@pytest.fixture
def write(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    for name in list(os.environ):
        if name.startswith("MG_"):
            monkeypatch.delenv(name)

    def _write(text, name="mg.yaml"):
        (tmp_path / name).write_text(text, encoding="utf-8")

    return _write


@pytest.mark.parametrize(
    "value", ["0123", "yes", "1e5", "a: b", "a #b", "'q\"", "*x", "{y}", "${Z}", "a\nb: c"]
)
@pytest.mark.parametrize(
    "layout",
    [
        "database:\n  password: ${PW}\n",
        'database:\n  password: "${PW}"\n',
        "database: {password: ${PW}, host: h}\n",
    ],
)
def test_value_is_bound_unchanged(write, monkeypatch, layout, value):
    monkeypatch.setenv("PW", value)
    write(layout)
    assert load_config()["database"]["password"] == value


def test_only_used_references_must_be_set(write):
    write(
        "# ${UNSET_A}\nhooks: {pre_apply: 'echo ${UNSET_B}'}\n"
        "envs:\n  dev: {database: {host: h}}\n"
        "  prod: {database: {password: ${UNSET_C}}}\n"
    )
    assert load_config(env="dev")["database"] == {"host": "h"}
    with pytest.raises(RuntimeError, match="UNSET_C"):
        load_config(env="prod")
    with pytest.raises(RuntimeError, match="UNSET_B"):
        load_hooks(env="dev")


def test_yaml_errors_do_not_quote_the_file(write):
    write("database:\n  password: a: Secr3t\n")
    with pytest.raises(RuntimeError, match="line 2") as e:
        load_config()
    assert "Secr3t" not in str(e.value)
    assert e.value.__cause__ is None and e.value.__suppress_context__


@pytest.mark.parametrize("value", ["true", "'x'", "1.5", "9223372036854775808", "[1]"])
def test_invalid_lock_id_is_refused(write, value):
    write(f"lock_id: {value}\n")
    with pytest.raises(RuntimeError, match="lock_id"):
        load_config()


def test_lock_id_and_schema_precedence(write, monkeypatch):
    write(
        "lock_id: 1\nhistory_schema: root_s\n"
        "envs:\n  dev: {lock_id: ${LOCK}, history_schema: dev_s}\n"
    )
    monkeypatch.setenv("LOCK", "-7")
    assert load_config()["lock_id"] == 1
    dev = load_config(env="dev")
    assert (dev["lock_id"], dev["history_schema"]) == (-7, "dev_s")
    monkeypatch.setenv("MG_LOCK_ID", "9")
    dev = load_config(env="dev")
    assert (dev["lock_id"], dev["history_schema"]) == (9, "dev_s")


def test_hooks_of_a_profile_replace_root_hooks_by_name(write, monkeypatch):
    monkeypatch.setenv("TOKEN", "s3cret")
    write(
        "hooks: {pre_apply: root-pre, post_apply: 'notify ${TOKEN}'}\n"
        "envs:\n  prod: {hooks: {pre_apply: prod-pre}}\n"
    )
    hooks = load_hooks(env="prod")
    assert hooks["pre_apply"].command == "prod-pre"
    assert hooks["post_apply"] == ("notify ${TOKEN}", "notify s3cret")


@pytest.mark.parametrize(
    "hooks", ["{pre-apply: x}", "{pre_apply: [x]}", "{pre_apply: 1}", "[pre_apply]"]
)
def test_invalid_hooks_are_refused(write, hooks):
    write(f"hooks: {hooks}\n")
    with pytest.raises(RuntimeError, match="[Hh]ook"):
        load_hooks()


def test_env_file_comes_from_the_current_directory(write, monkeypatch):
    monkeypatch.setenv("MG_DB_HOST", "from-shell")
    write("MG_DB_HOST=from-file\nMG_DB_NAME=from-file\n", name=".env")
    try:
        database = load_config()["database"]
    finally:
        os.environ.pop("MG_DB_NAME", None)
    assert database == {"host": "from-shell", "dbname": "from-file"}


def test_history_variable_of_stabilize_is_ignored(write, monkeypatch):
    write("history_schema: own\n")
    monkeypatch.setenv("MG_HISTORY_SCHEMA", "stabilize_history")
    assert load_config()["history_schema"] == "own"
    write("lock_id: 1\n")
    assert "history_schema" not in load_config()


@pytest.mark.parametrize("name", ["site-packages", "dist-packages"])
def test_env_search_stays_inside_installed_packages(write, tmp_path, monkeypatch, name):
    write("MG_LOCK_ID=5\n", name=".env")
    package = tmp_path / "venv" / name / "guest"
    package.mkdir(parents=True)
    (tmp_path / "venv" / "other").mkdir()
    monkeypatch.setenv("MG_LOCK_ID", "")
    monkeypatch.delenv("MG_LOCK_ID")
    monkeypatch.chdir(package)
    assert "lock_id" not in load_config()
    (package / ".env").write_text("MG_LOCK_ID=6\n", encoding="utf-8")
    assert load_config()["lock_id"] == 6
    monkeypatch.delenv("MG_LOCK_ID")
    monkeypatch.chdir(tmp_path / "venv" / "other")
    assert load_config()["lock_id"] == 5
