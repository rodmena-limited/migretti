import os
import uuid

import psycopg
import pytest

from migretti import core, db
from migretti.runner import _Session

TEST_DB_URL = os.environ.get(
    "MIGRETTI_TEST_DB_URL",
    "postgresql://postgres:postgres@localhost:5432/migretti_test",
)


@pytest.fixture
def db_url():
    return TEST_DB_URL


@pytest.fixture
def pooled(monkeypatch):
    """Connections on which SET commands ran first, as behind a session pooler."""
    commands = []
    original = db.get_connection

    def get_connection(env=None):
        conn = original(env)
        for command in commands:
            conn.execute(command)
        return conn

    monkeypatch.setattr(core, "get_connection", get_connection)
    return commands


def _migration(tmp_path, number, up, header=""):
    folder = tmp_path / "migrations"
    folder.mkdir(exist_ok=True)
    (folder / f"000{number}_m.sql").write_text(
        f"{header}-- migrate: up\n{up}\n-- migrate: down\nSELECT 1;\n"
    )


STATE = (
    "INSERT INTO public.state SELECT current_setting('search_path'), current_user, "
    "session_user, current_setting('work_mem'), current_setting('statement_timeout');"
)
CHANGES = "SET search_path = pg_catalog; SET work_mem = '1MB'; RESET ROLE; SET statement_timeout = 0;"


@pytest.mark.parametrize("header", ["", "-- migrate: no-transaction\n"])
def test_settings_made_with_set_stay_for_every_migration(tmp_path, monkeypatch, db_url, pooled, header):
    role = f"owner_{uuid.uuid4().hex[:8]}"
    login = f"login_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(db_url, autocommit=True) as conn:
        conn.execute(f"CREATE ROLE {role}")
        conn.execute(f"CREATE ROLE {login} SUPERUSER IN ROLE {role}")
        conn.execute("DROP TABLE IF EXISTS public.state, public._migrations, public._migrations_log")
        conn.execute("CREATE TABLE public.state (path text, role text, login text, mem text, wait text)")
        conn.execute(f"GRANT ALL ON public.state TO {role}")
        conn.execute(f"GRANT ALL ON SCHEMA public TO {role}")
    try:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("MG_DATABASE_URL", db_url)
        pooled.extend(
            [
                'SET search_path = "Odd ""name", public',
                "SET work_mem = '5MB'",
                "SET statement_timeout = '45s'",
                f"SET SESSION AUTHORIZATION {login}",
                f"SET ROLE {role}",
            ]
        )
        for number in (1, 2, 3):
            _migration(tmp_path, number, f"{STATE}\n{CHANGES}", header)
        core.apply_migrations()
        with psycopg.connect(db_url) as conn:
            rows = conn.execute("SELECT * FROM public.state").fetchall()
        assert rows == [('"Odd ""name", public', role, login, "5MB", "45s")] * 3
    finally:
        with psycopg.connect(db_url, autocommit=True) as conn:
            conn.execute("DROP TABLE IF EXISTS public.state, public._migrations, public._migrations_log")
            for name in (login, role):
                conn.execute(f"DROP OWNED BY {name}")
                conn.execute(f"DROP ROLE {name}")


def test_settings_stay_after_a_failed_migration(tmp_path, monkeypatch, db_url, pooled):
    schema = f"tenant_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(db_url, autocommit=True) as conn:
        conn.execute(f"CREATE SCHEMA {schema}")
    try:
        monkeypatch.chdir(tmp_path)
        monkeypatch.setenv("MG_DATABASE_URL", db_url)
        pooled.append(f"SET search_path = {schema}")
        _migration(tmp_path, 1, "SET search_path = public; SELECT 1/0;", "-- migrate: no-transaction\n")
        with pytest.raises(psycopg.errors.DivisionByZero):
            core.apply_migrations()
        with psycopg.connect(db_url) as conn:
            status = conn.execute(f"SELECT status FROM {schema}._migrations").fetchall()
        assert status == [("failed",)]
    finally:
        with psycopg.connect(db_url, autocommit=True) as conn:
            conn.execute(f"DROP SCHEMA {schema} CASCADE")


def _other_values(setting, kind, choices):
    if kind == "bool":
        return ["off" if setting == "on" else "on"]
    if kind == "enum":
        return [choice for choice in choices if choice != setting]
    if kind in ("integer", "real"):
        return [str(int(float(setting)) + step) for step in (100000, 1, -1)]
    return []


def test_each_setting_of_the_server_can_be_restored(db_url):
    lost = []
    tested = 0
    with psycopg.connect(db_url, autocommit=True) as conn:
        rows = conn.execute(
            "SELECT name, setting, vartype, enumvals FROM pg_settings "
            "WHERE context IN ('user', 'superuser')"
        ).fetchall()
        for name, setting, kind, choices in rows:
            for value in [*_other_values(setting, kind, choices), setting]:
                try:
                    conn.execute("SELECT set_config(%s, %s, false)", (name, value))
                    break
                except psycopg.Error:
                    continue
            else:
                continue
            tested += 1
            query = "SELECT setting FROM pg_settings WHERE name = %s"
            before = conn.execute(query, (name,)).fetchone()
            session = _Session.read(conn)
            session.restore(conn)
            if conn.execute(query, (name,)).fetchone() != before:
                lost.append(name)
            conn.execute("RESET ALL")
    assert lost == []
    assert tested > 150
