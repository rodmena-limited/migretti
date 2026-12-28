import hashlib

from _harness import run

EMPTY_PAIR_FIRST = """-- migration: ready
-- id: 0001

-- migrate: up


-- migrate: down


-- migrate: up

DO $$ BEGIN CREATE TABLE a (id int); END $$;

-- migrate: down

DROP TABLE a;
"""


def check(p, expect):
    p.write("migrations/0001_ready.sql", EMPTY_PAIR_FIRST)
    r = p.mg("apply", "--dry-run")
    expect("a dry run accepts an empty pair of markers", r.returncode == 0, r)
    r = p.mg("apply")
    expect("the SQL after the last marker runs", r.returncode == 0 and p.relation("a") == "a", r)
    stored = p.query("SELECT checksum FROM _migrations")
    wanted = hashlib.sha256(EMPTY_PAIR_FIRST.encode()).hexdigest()
    expect("the checksum covers the unchanged file", stored == [(wanted,)], stored)
    r = p.mg("verify")
    expect("verify accepts the file", r.returncode == 0, r)
    r = p.mg("down", "--yes")
    expect("the last down section runs", r.returncode == 0 and p.relation("a") is None, r)
    r = p.mg("apply")
    expect("it can be applied again", r.returncode == 0 and p.relation("a") == "a", r)

    p.write(
        "migrations/0002_mistyped.sql",
        "-- migrate: up\nCREATE TABLE b (id int);\n-- migrate: up\nDROP TABLE b;\n",
    )
    r = p.mg("apply")
    expect(
        "a second marker after SQL is refused",
        r.returncode == 1 and "has a second" in r.stdout,
        r,
    )
    expect("nothing of that file ran", p.query("SELECT count(*) FROM _migrations") == [(1,)])


run("A repeated marker is refused only when SQL could run in the wrong direction", check)
