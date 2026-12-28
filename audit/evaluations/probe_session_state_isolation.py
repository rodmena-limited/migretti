from _harness import project, run


def build(p):
    p.query("CREATE SCHEMA app")
    p.migration("0001_a.sql", "SET search_path TO app;\nCREATE TABLE one (id int);")
    p.migration("0002_b.sql", "CREATE TABLE two (id int);")


def location(p):
    rows = p.query(
        "SELECT schemaname FROM pg_tables WHERE tablename = 'two' "
        "AND schemaname IN ('app', 'public')"
    )
    return [r[0] for r in rows]


def check(p, expect):
    build(p)
    r = p.mg("apply")
    with project() as q:
        build(q)
        first, second = q.mg("up"), q.mg("up")
        expect(
            "one batch and two single runs give the same schema",
            r.returncode == first.returncode == second.returncode == 0
            and location(p) == location(q) == ["public"],
            f"batch={location(p)} single={location(q)}\n{r.stdout}{second.stdout}",
        )


run("Session settings of one migration do not affect the next one", check)
