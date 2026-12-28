from _harness import run


def check(p, expect):
    p.write(
        "migrations/0001_a.sql",
        "-- migrate: up\nCREATE TABLE a (id int);\n-- migrate:down\nDROP TABLE a;\n",
    )
    r = p.mg("apply")
    expect(
        "'-- migrate:down' never runs as part of the up section",
        r.returncode != 0 or p.relation("a") == "a",
        f"a={p.relation('a')} history={p.state()}\n{r.stdout}",
    )
    p.write("migrations/0001_a.sql", "-- migrate: up\nCREATE TABLE IF NOT EXISTS a (id int);\n")
    p.mg("apply")
    p.write(
        "migrations/0002_b.sql",
        "-- migrate: up\nCREATE TABLE b (id int);\n-- migrate: down\n"
        "-- migrate: upgrade note, tables go away here\nDROP TABLE b;\n",
    )
    r = p.mg("apply")
    expect(
        "'-- migrate: upgrade ...' does not open an up section",
        r.returncode != 0 or p.relation("b") == "b",
        f"b={p.relation('b')} history={p.state()}\n{r.stdout}",
    )
    p.write(
        "migrations/0002_b.sql",
        "CREATE TABLE early (id int);\n-- migrate: up\nCREATE TABLE b2 (id int);\n",
    )
    p.mg("fix", "0002", "--remove")
    r = p.mg("apply")
    expect(
        "SQL before the first marker is not dropped silently",
        r.returncode != 0 or p.relation("early") == "early",
        r,
    )


run("Section markers are never misread and SQL is never dropped", check)
