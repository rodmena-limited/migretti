from _harness import run


def check(p, expect):
    for n in range(1, 9):
        p.migration(f"{n:04d}_m.sql", f"CREATE TABLE t{n} (id int);")
    p.migration("0009_d.sql", "DEALLOCATE ALL;", header="-- migrate: no-transaction")
    p.migration("0010_e.sql", "CREATE TABLE t10 (id int);")
    r = p.mg("apply")
    expect("the batch completes", r.returncode == 0, r)
    expect("all ten are recorded", list(p.state().values()) == ["applied"] * 10, p.state())


run("Bookkeeping does not depend on prepared statements", check)
