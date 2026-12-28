from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.migration(
        "0002_b.sql",
        "ALTER TABLE a ADD x int;\nSELECT 1/0;",
        "ALTER TABLE a DROP x;",
        header="-- migrate: no-transaction",
    )
    p.mg("apply")
    r = p.mg("down")
    expect("rollback is refused while dirty", r.returncode != 0, r)
    expect("the earlier migration is untouched", p.relation("a") == "a")
    p.query("ALTER TABLE a DROP x")
    p.mg("fix", "0002", "--remove")
    r = p.mg("down")
    expect("rollback works after the fix", r.returncode == 0 and not p.relation("a"), r)


run("A dirty database refuses rollbacks until it is fixed", check)
