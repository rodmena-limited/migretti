import os

from _harness import run


def files(p):
    return sorted(f for f in os.listdir(p.path("migrations")) if f.endswith(".sql"))


def check(p, expect):
    r = p.mg("create", "добавить")
    expect("create refuses a name that gives an empty slug", r.returncode != 0 and not files(p), r)
    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    p.migration("0002_b.sql", "CREATE TABLE b (id int);")
    r = p.mg("squash", "!!!")
    applied = p.mg("apply")
    expect(
        "squash never loses the pending SQL",
        p.relation("a") == "a" and p.relation("b") == "b",
        f"squash exit={r.returncode} files={files(p)}\n{applied.stdout}",
    )


run("A migration name that cannot be used as a filename is refused", check)
