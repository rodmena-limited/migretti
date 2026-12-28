from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.migration(
        "0002_i.sql",
        "CREATE INDEX CONCURRENTLY i ON a (id);",
        "DROP INDEX CONCURRENTLY i;",
        header="-- migrate: no-transaction",
    )
    s = p.mg("squash", "combined")
    r = p.mg("apply")
    expect(
        "the pending SQL still applies after the squash command",
        r.returncode == 0 and p.relation("i") == "i",
        f"squash exit={s.returncode}\n{s.stdout}{r.stdout}",
    )


run("Squash never turns applicable migrations into one that fails", check)
