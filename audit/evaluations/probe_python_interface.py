import json
import os
import subprocess
import sys

from _harness import MG, database_url, run

PYTHON = os.path.join(os.path.dirname(os.path.abspath(MG)), "python")

SNAPSHOT = """
import json, sys
from migretti.db import get_connection, tracking_tables_exist
from migretti.core import get_applied_migrations_details, check_failed_migrations

def read(conn):
    if not tracking_tables_exist(conn):
        return {"tracking": False, "applied": {}, "failed": []}
    return {
        "tracking": True,
        "applied": {i: c for i, _n, c in get_applied_migrations_details(conn)},
        "failed": [i for i, _n in check_failed_migrations(conn)],
    }

conn = get_connection()
states = {}
for schema in sys.argv[1:]:
    conn.execute("SELECT set_config('search_path', %s, false)", (schema,))
    states[schema] = read(conn)
conn.close()
print("STATE " + json.dumps(states))
"""

WRAPPER = """
import os, sys
from migretti.__main__ import main
from migretti.db import advisory_lock, get_connection, get_lock_id

if sys.argv[1] in ("apply", "up"):
    conn = get_connection()
    try:
        with advisory_lock(conn, get_lock_id()):
            conn.execute("CREATE SCHEMA IF NOT EXISTS wrapped_history")
    finally:
        conn.close()
main()
"""

LIBRARY = """
from migretti.core import (
    apply_migrations, ensure_schema, get_applied_migrations, get_head,
    get_migration_files, get_migration_status, parse_migration_sql,
    rollback_migrations, verify_checksums,
)
from migretti.db import get_connection
from migretti.hooks import execute_hook

conn = get_connection()
ensure_schema(conn)
assert get_applied_migrations(conn) == set()
apply_migrations()
assert get_applied_migrations(conn) == {"0001"}, get_applied_migrations(conn)
assert verify_checksums() is True
assert get_head()["id"] == "0001"
assert get_migration_status()[0]["status"] == "applied"
path = get_migration_files()[0][2]
up, down, no_transaction = parse_migration_sql(open(path).read(), path)
assert "CREATE TABLE a" in up and "DROP TABLE a" in down and no_transaction is False
execute_hook("pre_apply")
rollback_migrations(1)
assert get_applied_migrations(conn) == set()
conn.close()
print("LIBRARY OK")
"""


def check(p, expect):
    def python(code, *args, url=None):
        return subprocess.run(
            [PYTHON, "-c", code, *args],
            cwd=p.root,
            env=p.environ(url),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=60,
        )

    def snapshot(*schemas):
        r = python(SNAPSHOT, *schemas)
        line = next((x for x in r.stdout.splitlines() if x.startswith("STATE ")), None)
        return r, json.loads(line[6:]) if line else {}

    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    r = python(LIBRARY)
    expect("a Python program can apply, verify, read and roll back", "LIBRARY OK" in r.stdout, r)

    p.migration(
        "0002_b.sql",
        "CREATE TABLE b (id int);\nSELECT 1/0;",
        header="-- migrate: no-transaction",
    )
    p.query("CREATE SCHEMA empty")
    p.mg("apply")
    r, state = snapshot("public", "empty")
    expect(
        "applied and unfinished migrations are read per schema",
        state.get("empty") == {"tracking": False, "applied": {}, "failed": []}
        and list(state.get("public", {}).get("applied", {})) == ["0001"]
        and state["public"]["failed"] == ["0002"],
        r,
    )
    p.query("UPDATE _migrations SET status = 'running' WHERE id = '0002'")
    r, state = snapshot("public")
    expect(
        "an interrupted migration is also read as unfinished",
        state.get("public", {}).get("failed") == ["0002"],
        r,
    )

    p.query("DROP TABLE _migrations, _migrations_log, a, b")
    os.remove(p.path("migrations/0002_b.sql"))
    url = database_url(p.db_name, query="options=-csearch_path%3Dwrapped_history")
    r = python(WRAPPER, "status", url=url)
    expect(
        "a wrapper reads the status before its history schema exists",
        r.returncode == 0 and "Pending" in r.stdout,
        r,
    )
    for command in ("down", "verify"):
        r = python(WRAPPER, command, url=url)
        expect(
            f"a wrapper's {command} works before its history schema exists",
            r.returncode == 0,
            r,
        )
    p.write("migrations/0001_a.sql", "-- migrate: up\nCREATE TABLE public.a (id int);\n-- migrate: down\nDROP TABLE public.a;\n")
    r = python(WRAPPER, "apply", url=url)
    expect(
        "a wrapper keeps its history in its own schema",
        r.returncode == 0
        and p.relation("wrapped_history._migrations") is not None
        and p.relation("public._migrations") is None
        and p.relation("public.a") is not None,
        r,
    )
    r = python(WRAPPER, "down", url=url)
    expect("a wrapper rolls back", r.returncode == 0 and p.relation("public.a") is None, r)


if not os.path.exists(PYTHON):
    print(f"SKIP no Python interpreter beside {MG}")
    sys.exit(3)
run("Python programs that use migretti as a library keep working", check)
