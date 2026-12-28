from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);\nCOMMIT;")
    r = p.mg("apply", "--dry-run")
    expect("dry run leaves no table behind", p.relation("a") is None, r)
    p.query("CREATE TABLE keep (id int)")
    p.migration("0001_a.sql", "SELECT 1;", "DROP TABLE keep;\nCOMMIT;")
    p.mg("apply")
    r = p.mg("down", "--dry-run")
    expect("rollback dry run drops nothing", p.relation("keep") == "keep", r)


run("A dry run never changes the database, whatever the SQL contains", check)
