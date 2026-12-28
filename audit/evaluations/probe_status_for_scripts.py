import os
import shutil

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    r = p.mg("status", "--check")
    expect(
        "3 while a migration is pending",
        r.returncode == 3 and "Pending: 1" in r.stdout,
        r,
    )
    p.mg("apply")
    r = p.mg("status", "--check")
    expect(
        "0 when every file is applied",
        r.returncode == 0 and "Applied: 1" in r.stdout,
        r,
    )

    p.migration(
        "0002_b.sql",
        "CREATE TABLE b (id int);\nSELECT 1/0;",
        header="-- migrate: no-transaction",
    )
    p.mg("apply")
    r = p.mg("status")
    expect(
        "the lines and the status without --check are unchanged",
        r.returncode == 0
        and r.stdout.splitlines()
        == ["Total migrations: 2", "Applied: 1", "Pending: 0", "Failed: 1"],
        r,
    )
    r = p.mg("status", "--check")
    expect(
        "4 while a migration is unfinished, although Pending is 0", r.returncode == 4, r
    )
    p.migration("0003_c.sql", "SELECT 1;")
    r = p.mg("status", "--check")
    expect(
        "4 also when another one is pending",
        r.returncode == 4 and "Pending: 1" in r.stdout,
        r,
    )
    p.query("UPDATE _migrations SET status = 'running' WHERE id = '0002'")
    os.remove(p.path("migrations/0002_b.sql"))
    r = p.mg("status", "--check")
    expect("4 when the file of the unfinished migration is gone", r.returncode == 4, r)
    shutil.rmtree(p.path("migrations"))
    r = p.mg("status", "--check")
    expect("1 for an error", r.returncode == 1, r)


run("A script can learn from the exit status whether a deployment may go on", check)
