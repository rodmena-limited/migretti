import os

from _harness import run


def check(p, expect):
    hooks = "hooks:\n  pre_apply: touch pre_ran\n  post_apply: touch post_ran\n"
    p.write("mg.yaml", hooks)
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nREVOKE ALL ON _migrations, _migrations_log FROM PUBLIC;",
    )
    p.migration(
        "0002_b.sql",
        "DO $$ BEGIN IF NOT EXISTS (SELECT 1 FROM _migrations WHERE id = '0001') "
        "THEN RAISE EXCEPTION '0001 is not recorded'; END IF; END $$;",
    )
    r = p.mg("apply", "--dry-run")
    expect("migrations can refer to the tracking tables", r.returncode == 0, r)
    expect(
        "no tracking table created",
        p.relation("_migrations") is None and p.relation("_migrations_log") is None,
    )
    p.write("mg.yaml", f"history_schema: missing\n{hooks}")
    r = p.mg("apply", "--dry-run")
    p.write("mg.yaml", hooks)
    expect(
        "no schema created for the history",
        p.query("SELECT 1 FROM pg_namespace WHERE nspname = 'missing'") == [],
        r,
    )
    expect("pre_apply hook not executed", not os.path.exists(p.path("pre_ran")))
    expect("post_apply hook not executed", not os.path.exists(p.path("post_ran")))
    r = p.mg("apply")
    expect("control: a real apply creates the table", p.relation("a") == "a", r)
    expect("control: a real apply runs hooks", os.path.exists(p.path("post_ran")))
    r = p.mg("rollback", "2", "--dry-run")
    expect(
        "a dry-run rollback keeps the history",
        r.returncode == 0 and p.query("SELECT count(*) FROM _migrations") == [(2,)],
        r,
    )


run("A dry run creates no tracking tables and runs no hooks", check)
