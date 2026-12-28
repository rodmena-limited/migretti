from _harness import database_url, run

UP = "CREATE TABLE IF NOT EXISTS public.t1 (id int);\nINSERT INTO public.t1 VALUES (1);"


def check(p, expect):
    def rows():
        return p.query("SELECT count(*) FROM public.t1")[0][0]

    p.migration("0001_first.sql", UP, "DROP TABLE public.t1;")
    p.write("mg.yaml", "history_schema: first_use\n")
    r = p.mg("apply")
    expect(
        "a missing schema is created when no other history has the migrations",
        r.returncode == 0
        and p.relation("first_use._migrations") is not None
        and rows() == 1,
        r,
    )
    p.write("mg.yaml", "history_schema: publik\n")
    for command in (
        ["status"],
        ["verify"],
        ["apply"],
        ["apply", "--dry-run"],
        ["down"],
    ):
        r = p.mg(*command)
        expect(
            f"a mistyped schema stops mg {' '.join(command)} and names the right one",
            r.returncode == 1 and "publik" in r.stdout and "first_use" in r.stdout,
            r,
        )
    expect(
        "nothing ran again and no schema was created",
        rows() == 1
        and p.query("SELECT count(*) FROM pg_namespace WHERE nspname = 'publik'")
        == [(0,)],
    )

    p.query("CREATE SCHEMA publik")
    r = p.mg("apply", "--dry-run")
    expect(
        "a dry run gives the warning before anything runs",
        r.returncode == 0
        and "WARNING" in r.stdout
        and "'first_use'" in r.stdout
        and rows() == 1,
        r,
    )
    r = p.mg("apply")
    expect(
        "an existing empty schema starts a separate history with a warning",
        r.returncode == 0
        and "WARNING" in r.stdout
        and "'first_use'" in r.stdout
        and rows() == 2,
        r,
    )
    r = p.mg("apply")
    expect(
        "the warning appears only at the start",
        r.returncode == 0 and "WARNING" not in r.stdout,
        r,
    )

    p.write("mg.yaml", "{}\n")
    p.query("CREATE SCHEMA tenant")
    url = database_url(p.db_name, query="options=-csearch_path%3Dtenant")
    r = p.mg("apply", url=url)
    expect(
        "a search_path that hides the history gives a warning and still works for tenants",
        r.returncode == 0
        and "WARNING" in r.stdout
        and p.relation("tenant._migrations") is not None,
        r,
    )

    p.query("CREATE SCHEMA other_product")
    p.migration(
        "0001_first.sql", UP + "\n-- a different product", "DROP TABLE public.t1;"
    )
    r = p.mg(
        "apply",
        url=database_url(p.db_name, query="options=-csearch_path%3Dother_product"),
    )
    expect(
        "another product with the same id and name gives no warning",
        r.returncode == 0 and "WARNING" not in r.stdout,
        r,
    )
    p.query("CREATE SCHEMA empty_place")
    p.write("mg.yaml", "history_schema: empty_place\n")
    r = p.mg(
        "verify", url=database_url(p.db_name, query="options=-csearch_path%3Dpublic")
    )
    expect(
        "verify without a history stays successful and warns that it compared nothing",
        r.returncode == 0
        and "nothing was compared" in r.stdout
        and "WARNING" in r.stdout,
        r,
    )


run("A history in another schema is noticed before migrations run again", check)
