import os

from _harness import run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\0\nCREATE TABLE b (id int);",
        "DROP TABLE a;",
    )
    r = p.mg("apply")
    expect(
        "apply refuses the file before any SQL runs",
        r.returncode == 1 and "NUL" in r.stdout and not p.relation("a"),
        r,
    )
    r = p.mg("apply", "--dry-run")
    expect("the dry run refuses it", r.returncode == 1 and "NUL" in r.stdout, r)

    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\0\nCREATE TABLE b (id int);",
        header="-- migrate: no-transaction",
    )
    r = p.mg("apply")
    expect(
        "a non-transactional migration is refused without a row in the history",
        r.returncode == 1
        and not p.relation("a")
        and p.query("SELECT count(*) FROM _migrations") == [(0,)],
        r,
    )

    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nCREATE TABLE b (id int);",
        "DROP TABLE a;\0\nDROP TABLE b;",
    )
    p.mg("apply")
    r = p.mg("down")
    expect(
        "a rollback refuses such down SQL and keeps the history",
        r.returncode == 1
        and p.relation("a") == "a"
        and p.query("SELECT count(*) FROM _migrations") == [(1,)],
        r,
    )
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nCREATE TABLE b (id int);",
        "DROP TABLE a;\nDROP TABLE b;",
    )
    r = p.mg("down")
    expect(
        "the corrected file rolls back",
        r.returncode == 0 and not p.relation("a") and not p.relation("b"),
        r,
    )

    os.makedirs(p.path("seeds"))
    p.write("seeds/one.sql", "CREATE TABLE s (id int);\0 CREATE TABLE t (id int);")
    r = p.mg("seed")
    expect("a seed is refused", r.returncode == 1 and not p.relation("s"), r)

    p.write("migrations/0009_end.sql", "-- migrate: up\nCREATE TABLE at_end (id int);\n\x00\x00\n")
    r = p.mg("apply", "--allow-out-of-order")
    expect("a NUL character after the last statement does no harm", p.relation("at_end") == "at_end", r)


run("SQL after a NUL character is never dropped in silence", check)
