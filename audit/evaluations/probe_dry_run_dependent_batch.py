from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int PRIMARY KEY);", "DROP TABLE a;")
    p.migration(
        "0002_b.sql", "CREATE TABLE b (a_id int REFERENCES a (id));", "DROP TABLE b;"
    )
    r = p.mg("apply", "--dry-run")
    expect("a batch that applies also passes its dry run", r.returncode == 0, r)
    expect("nothing persisted", p.relation("a") is None and p.relation("b") is None)
    r = p.mg("apply")
    expect("control: the batch applies", r.returncode == 0, r)
    r = p.mg("rollback", "2", "--dry-run")
    expect("a rollback of 2 passes its dry run", r.returncode == 0, r)
    expect("rollback dry run persisted nothing", p.relation("b") == "b")
    p.migration("0003_bad.sql", "ALTER TABLE missing ADD x int;")
    r = p.mg("apply", "--dry-run")
    expect("control: a broken migration still fails its dry run", r.returncode != 0, r)


run("A dry run verdict matches the real run for dependent migrations", check)
