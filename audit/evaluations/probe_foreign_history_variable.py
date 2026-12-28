from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE IF NOT EXISTS a (id int);", "DROP TABLE a;")
    r = p.mg("apply")
    expect("the first apply succeeds", r.returncode == 0, r)
    for name in ("MG_HISTORY_SCHEMA", "MIGRETTI_HISTORY_SCHEMA"):
        other = {name: "elsewhere"}
        r = p.mg("apply", env=other)
        expect(f"{name} does not repeat a migration", "Applied" not in r.stdout, r)
        expect(f"{name} creates no history", not p.relation("elsewhere._migrations"))
        r = p.mg("list", env=other)
        expect(f"{name}: list shows the migration as applied", "| applied" in r.stdout, r)
    p.query("CREATE SCHEMA elsewhere")
    p.write("mg.yaml", "history_schema: elsewhere\n")
    r = p.mg("apply")
    expect(
        "control: history_schema in mg.yaml selects the schema",
        r.returncode == 0 and "Applied" in r.stdout and p.relation("elsewhere._migrations"),
        r,
    )


run("An environment variable of another tool does not move the history", check)
