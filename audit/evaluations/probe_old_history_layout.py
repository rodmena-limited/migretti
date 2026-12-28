from _harness import run

OLD = (
    "CREATE TABLE {}._migrations (id varchar(26) PRIMARY KEY, name varchar(255) NOT NULL, "
    "applied_at timestamptz NOT NULL DEFAULT now(), checksum varchar(64))"
)


def check(p, expect):
    p.query("CREATE SCHEMA other")
    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    url = p.url + ("&" if "?" in p.url else "?") + "options=-csearch_path%3Dother"
    r = p.mg("apply", url=url)
    expect("control: the other schema has a current history", r.returncode == 0, r)
    p.query(OLD.format("public"))
    p.migration("0001_a.sql", "CREATE TABLE b (id int);")
    r = p.mg("apply")
    expect("an old history without a status column is upgraded", r.returncode == 0, r)


run("An old history table is upgraded even if another schema has a new one", check)
