import os

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    p.migration("0002_b.sql", "SELECT 1;")
    p.mg("apply")
    os.remove(p.path("migrations", "0002_b.sql"))
    r = p.mg("list")
    expect("list shows the applied migration without a file", "0002" in r.stdout, r)
    r = p.mg("status")
    expect("status mentions it", "In the history without a file: 1" in r.stdout, r)
    expect(
        "total, applied and pending count the files only",
        r.stdout.splitlines()[:3]
        == ["Total migrations: 1", "Applied: 1", "Pending: 0"],
        r,
    )


run("status and list show applied migrations that have no file", check)
