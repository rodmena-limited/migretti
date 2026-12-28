import os

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    p.mg("apply")
    r = p.mg("verify")
    expect("verify passes for an unchanged file", r.returncode == 0, r)
    p.migration("0001_a.sql", "SELECT 2;")
    r = p.mg("verify")
    expect("verify fails for a changed file", r.returncode != 0, r)
    r = p.mg("down")
    expect("rollback mentions the changed file", "changed" in r.stdout.lower(), r)
    p.mg("apply")
    os.remove(p.path("migrations", "0001_a.sql"))
    r = p.mg("verify")
    expect("verify fails for a missing file", r.returncode != 0, r)


run("Changes to applied migration files are reported", check)
