from _harness import run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nCREATE TABLE b (id int);",
        "DROP TABLE b;\nSELECT 1/0;\nDROP TABLE a;",
        header="-- migrate: no-transaction",
    )
    p.mg("apply")
    r = p.mg("down")
    expect("the rollback fails", r.returncode != 0, r)
    expect("control: the rollback was partial", p.relation("a") and not p.relation("b"))
    expect(
        "history does not claim the migration is intact",
        p.state().get("0001") != "applied",
        p.state(),
    )
    again = p.mg("apply")
    expect("the next apply is blocked as dirty", "DIRTY" in again.stdout, again)


run("A partial non-transactional rollback is recorded as dirty", check)
