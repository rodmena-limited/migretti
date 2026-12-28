import os
import sys
import uuid

from _harness import MG, database_url, project, run

OLD = [p for p in os.environ.get("OLD_MG_BINS", "").split(os.pathsep) if p]


def with_path(url, path):
    joiner = "&" if "?" in url else "?"
    return f"{url}{joiner}options=-csearch_path%3D{path.replace(',', '%2C')}"


def write(p, creates=""):
    p.migration(
        "0001_first.sql",
        f"{creates}CREATE TABLE IF NOT EXISTS public.runs (n int);\n"
        "INSERT INTO public.runs VALUES (1);",
        "DELETE FROM public.runs WHERE n = 1;",
    )
    p.migration(
        "0002_second.sql",
        "INSERT INTO public.runs VALUES (2);",
        "DELETE FROM public.runs WHERE n = 2;",
    )


def runs(p):
    return [r[0] for r in p.query("SELECT n FROM public.runs ORDER BY n")]


def continues(p, url, expect, label, expected=(1, 2)):
    before = list(expected)
    listed = p.mg("list", url=url)
    verified = p.mg("verify", url=url)
    applied = p.mg("apply", url=url)
    expect(
        f"{label}: old state is recognised and nothing runs again",
        listed.stdout.count("| applied") == 2
        and verified.returncode == 0
        and "No pending" in applied.stdout
        and runs(p) == before,
        f"runs={runs(p)}\n{listed.stdout}{verified.stdout}{applied.stdout}",
    )
    p.migration(
        "0003_third.sql",
        "INSERT INTO public.runs VALUES (3);",
        "DELETE FROM public.runs WHERE n = 3;",
    )
    r = p.mg("apply", url=url)
    expect(f"{label}: a new migration runs once", runs(p) == [*before, 3], r)
    r = p.mg("rollback", "2", "--yes", url=url)
    expect(f"{label}: old and new migrations roll back", runs(p) == [1] * before.count(1), r)


def old_apply(p, old, url, times=1):
    for _ in range(times):
        r = p.run_with(old, "apply", url=url)
        if r.returncode != 0:
            raise RuntimeError(f"{old} failed: {r.stdout[-300:]}")
    if not p.query("SELECT 1 FROM pg_tables WHERE tablename = '_migrations'"):
        raise RuntimeError(f"{old} recorded no history, so there is nothing to upgrade")


def check_version(old, expect, version):
    with project() as p:
        write(p)
        old_apply(p, old, p.url)
        continues(p, p.url, expect, f"{version} default search_path")
    for path in ("own", "own,public"):
        with project() as p:
            p.query("CREATE SCHEMA own")
            write(p)
            old_apply(p, old, with_path(p.url, path))
            continues(p, with_path(p.url, path), expect, f"{version} search_path={path}")
    for times, expected in ((1, (1, 2)), (2, (1, 1, 2, 2))):
        with project() as p:
            role = f"probe_{uuid.uuid4().hex[:8]}"
            p.query(f"CREATE ROLE {role} LOGIN SUPERUSER PASSWORD 'pw'")
            try:
                write(p, f"CREATE SCHEMA IF NOT EXISTS {role};\n")
                url = database_url(p.db_name, role, "pw")
                old_apply(p, old, url, times)
                continues(p, url, expect, f"{version} role schema, {times} old run(s)", expected=expected)
            finally:
                p.query(f"DROP OWNED BY {role} CASCADE")
                p.query(f"DROP ROLE {role}")
    with project() as p:
        write(p, "CREATE SCHEMA IF NOT EXISTS app;\n")
        url = with_path(p.url, "app,public")
        old_apply(p, old, url)
        r = p.mg("apply", url=url)
        expect(
            f"{version} schema created by a migration: apply stops and names the setting",
            r.returncode != 0 and "history_schema" in r.stdout and runs(p) == [1, 2],
            r,
        )
        p.write("mg.yaml", "history_schema: public\n")
        continues(p, url, expect, f"{version} with the setting")


def check(p, expect):
    for old in OLD:
        version = os.path.basename(os.path.dirname(os.path.dirname(old)))
        check_version(old, expect, version)


if not OLD:
    print("SKIP OLD_MG_BINS is not set (paths of older mg commands, separated by ':')")
    sys.exit(3)
assert MG not in OLD
run("An upgrade from an older release keeps the history and repeats no migration", check)
