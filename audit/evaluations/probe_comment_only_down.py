from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "-- irreversible")
    p.mg("apply")
    r = p.mg("down")
    expect("rollback is refused", r.returncode != 0 and p.state()["0001"] == "applied", r)
    r = p.mg("down", "--allow-missing-down")
    expect("the documented flag allows it", r.returncode == 0, r)


run("A down section that holds only comments counts as empty", check)
