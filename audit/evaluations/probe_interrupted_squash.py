import os

from _harness import run


def check(p, expect):
    p.write(
        "migrations/01KDSQUASHED0000000000000A_all.sql.tmp",
        "-- migrate: up\nCREATE TABLE a (id int);\n-- migrate: down\nDROP TABLE a;\n",
    )
    os.makedirs(p.path("migrations/.squash_backup"))
    r = p.mg("apply")
    expect("apply reports the interrupted squash", r.returncode != 0, r)


run("A squash that died halfway is reported, not treated as nothing to do", check)
