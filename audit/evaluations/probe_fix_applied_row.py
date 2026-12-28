from _harness import run


def stored(p, mig_id):
    return p.query("SELECT checksum, applied_at FROM _migrations WHERE id = %s", (mig_id,))[0]


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.migration("0002_b.sql", "CREATE TABLE b (id int);", "DROP TABLE b;")
    p.mg("apply")
    before = stored(p, "0001")
    p.migration("0001_a.sql", "CREATE TABLE a (id int); -- edited", "DROP TABLE a;")
    expect("control: verify reports the edited file", p.mg("verify").returncode == 1)

    r = p.mg("fix", "0001", "--applied", "--yes")
    after = stored(p, "0001")
    expect("fix --applied updates the checksum of an applied migration", r.returncode == 0 and after[0] != before[0], r)
    expect("a warning says that the migration was not dirty", "was not dirty" in r.stdout, r)
    expect("verify passes again", p.mg("verify").returncode == 0)
    expect("the time of the apply is unchanged", after[1] == before[1])
    r = p.mg("down", "--yes")
    expect(
        "the newest migration is still the one rolled back",
        p.relation("a") == "a" and not p.relation("b"),
        r,
    )

    p.query("DROP TABLE a")
    r = p.mg("fix", "0001", "--remove", "--yes")
    expect(
        "fix --remove makes an applied migration pending and warns",
        r.returncode == 0 and p.state()["0001"] == "pending" and "runs its SQL again" in r.stdout,
        r,
    )
    r = p.mg("apply", "--yes")
    expect("the removed migration applies again", p.relation("a") == "a", r)


run("mg fix updates the record of an applied migration without changing its order", check)
