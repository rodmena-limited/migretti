from _harness import run


def check(p, expect):
    p.query("CREATE TABLE a (id int PRIMARY KEY)")
    p.query(
        "CREATE TABLE b (a_id int REFERENCES a (id) DEFERRABLE INITIALLY DEFERRED)"
    )
    p.migration("0001_x.sql", "INSERT INTO b VALUES (42);")
    real = p.mg("apply")
    expect("control: the real apply is refused at commit", real.returncode != 0, real)
    dry = p.mg("apply", "--dry-run")
    expect("the dry run is refused as well", dry.returncode != 0, dry)


run("A dry run reports violations of deferred constraints", check)
