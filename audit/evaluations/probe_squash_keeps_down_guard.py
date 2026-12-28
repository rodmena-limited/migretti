from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.migration("0002_b.sql", "CREATE TABLE b (id int);", "")
    s = p.mg("squash", "combined")
    p.mg("apply")
    before = p.state()
    r = p.mg("rollback", str(len(before)), "--yes")
    expect(
        "a rollback without down SQL for table b is refused",
        r.returncode != 0 and p.relation("b") == "b",
        f"squash exit={s.returncode}\n{s.stdout}rollback exit={r.returncode} history={p.state()}",
    )


run("Squashing does not hide a missing down section", check)
