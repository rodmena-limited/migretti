from _harness import database_url, run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.write(".env", "MG_ENV=staging\n")
    p.write(
        "mg.yaml",
        "database:\n  conninfo: postgresql://other.invalid/dev\n"
        f"envs:\n  staging:\n    database:\n      conninfo: {database_url(p.db_name)}\n"
        "hooks:\n  pre_apply: rm .env\n",
    )
    r = p.mg("apply", env={"MG_DATABASE_URL": None})
    expect(
        "a command keeps its profile when a hook removes the .env file",
        r.returncode == 0 and p.relation("a") == "a",
        r,
    )


run("The target of a command does not change while it runs", check)
