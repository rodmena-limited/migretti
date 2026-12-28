import uuid

from _harness import database_url, run


def check(p, expect):
    owner = f"probe_{uuid.uuid4().hex[:8]}"
    other = f"probe_{uuid.uuid4().hex[:8]}"
    p.query(f"CREATE ROLE {owner}")
    p.query(f"CREATE ROLE {other}")
    try:
        p.query(f"GRANT ALL ON SCHEMA public TO {owner}, {other}")
        options = f"-crole%3D{owner}%20-csearch_path%3Dpublic%20-clock_timeout%3D7s"
        url = database_url(p.db_name, query=f"options={options}")
        p.migration("0001_a.sql", "CREATE TABLE a (id int);")
        p.migration(
            "0002_b.sql",
            f"SET ROLE {other};\nSET lock_timeout = '1s';\nCREATE TABLE b (id int);",
        )
        p.migration(
            "0003_c.sql",
            "CREATE TABLE c AS SELECT current_setting('lock_timeout') AS value;",
        )
        r = p.mg("apply", url=url)
        owners = dict(
            p.query("SELECT tablename, tableowner FROM pg_tables WHERE schemaname = 'public'")
        )
        expect("the role of the connection owns the history", owners.get("_migrations") == owner, r)
        expect("a migration can change its own role", owners.get("b") == other, owners)
        expect("the next migration has the role of the connection", owners.get("c") == owner, owners)
        expect(
            "the next migration has the settings of the connection",
            p.query("SELECT value FROM c") == [("7s",)],
        )
        r = p.mg("rollback", "3", "--yes", url=url)
        expect("the role of the connection can roll back", r.returncode == 0, r)
    finally:
        for role in (owner, other):
            p.query(f"DROP OWNED BY {role} CASCADE")
            p.query(f"DROP ROLE {role}")


run("Role and settings from the connection string apply to every migration", check)
