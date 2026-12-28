import time

import psycopg

from _harness import database_url, run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE IF NOT EXISTS public.a (id int);",
        "DROP TABLE public.a;",
    )
    p.mg("apply")
    p.query("CREATE SCHEMA tenant")
    url = database_url(p.db_name, query="options=-csearch_path%3Dtenant")

    with psycopg.connect(p.url) as other:
        other.execute("LOCK TABLE public._migrations IN ACCESS EXCLUSIVE MODE")
        began = time.monotonic()
        r = p.mg("apply", url=url)
        seconds = time.monotonic() - began
    expect(
        "a locked history of somebody else does not block the start",
        r.returncode == 0 and seconds < 10,
        f"{seconds:.1f} s\n{r.stdout}",
    )

    p.query("DROP SCHEMA tenant CASCADE")
    p.query("CREATE SCHEMA tenant")
    p.migration("0002_b.sql", "SELECT pg_sleep(4);")
    running = p.start("apply", "--dry-run", url=url)
    time.sleep(2)
    held = p.query(
        "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation "
        "JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relname = '_migrations' AND n.nspname = 'public'"
    )
    active = p.query(
        "SELECT count(*) FROM pg_stat_activity WHERE query LIKE '%pg_sleep(4)%' AND pid <> pg_backend_pid()"
    )
    output, _ = running.communicate(timeout=60)
    expect(
        "the dry run was still busy at the time of the check", active == [(1,)], active
    )
    expect("it holds no lock on the history of somebody else", held == [(0,)], held)
    expect("the dry run succeeds", running.returncode == 0, output)

    role = f"{p.db_name}_limited"
    p.query(f"CREATE ROLE {role} LOGIN PASSWORD 'probe'")
    try:
        p.query(f"CREATE SCHEMA limited AUTHORIZATION {role}")
        p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
        p.migration("0002_b.sql", "SELECT 1;")
        r = p.mg(
            "apply",
            url=database_url(
                p.db_name, role, "probe", "options=-csearch_path%3Dlimited"
            ),
        )
        expect(
            "a user without access to the other history can start", r.returncode == 0, r
        )
    finally:
        p.query(f"DROP OWNED BY {role} CASCADE")
        p.query(f"DROP ROLE {role}")


run("Looking for a second history never blocks or changes it", check)
