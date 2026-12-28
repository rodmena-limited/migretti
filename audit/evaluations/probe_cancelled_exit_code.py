from _harness import run


def check(p, expect):
    p.write("mg.yaml", "envs:\n  prod:\n    database:\n      host: unused\n")
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    r = p.mg("apply", "--env", "prod", stdin="no\n")
    expect("answering no does not report success", r.returncode != 0 and not p.relation("a"), r)
    r = p.mg("apply", "--env", "prod", stdin="")
    expect("no terminal fails closed", r.returncode != 0 and not p.relation("a"), r)
    r = p.mg("apply", "--env", "prod", stdin="yes\n")
    expect("answering yes applies", r.returncode == 0 and p.relation("a") == "a", r)


run("A cancelled command never exits with success", check)
