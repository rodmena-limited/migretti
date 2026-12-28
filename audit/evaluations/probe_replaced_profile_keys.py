from urllib.parse import urlsplit

from _harness import run, tls_settings


def check(p, expect):
    parts = urlsplit(p.url)
    base = (
        f"host: {parts.hostname}, port: {parts.port}, user: {parts.username}, "
        f"password: {parts.password}, dbname: {p.db_name}"
    )
    tls = "".join(f", {key}: '{value}'" for key, value in tls_settings().items())
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.write(
        "mg.yaml",
        f"database: {{{base}{tls}, options: '-csearch_path=public'}}\n"
        f"envs:\n  dev:\n    database: {{{base}{tls}}}\n"
        f"  same:\n    database: {{{base}{tls}, options: ''}}\n"
        f"  url:\n    database: {{conninfo: '{p.url}'}}\n",
    )
    none = {"MG_DATABASE_URL": None}
    r = p.mg("apply", "--env", "dev", env=none)
    warnings = [x for x in r.stdout.splitlines() if "WARNING" in x and "envs.dev" in x]
    expect(
        "the lost key is named once and the command runs",
        r.returncode == 0
        and len(warnings) == 1
        and warnings[0].endswith("not used: options."),
        r,
    )
    expect("the warning shows no value", "search_path" not in r.stdout, r)
    for label, args, env in (
        ("the top-level section", [], none),
        ("a profile with all keys", ["--env", "same"], none),
        ("a profile with conninfo", ["--env", "url"], none),
        ("a set MG_DATABASE_URL", ["--env", "dev"], {}),
        (
            "a key from a variable",
            ["--env", "dev"],
            {**none, "MG_DB_HOST": parts.hostname},
        ),
    ):
        r = p.mg("status", *args, env=env)
        silent = "replaces the top-level" not in r.stdout
        expect(
            f"{label}: {'the options warning stays' if 'variable' in label else 'no warning'}",
            r.returncode == 0 and silent == ("variable" not in label),
            r,
        )

    p.write("mg.yaml", "database: ${UNUSED}\nenvs:\n  dev:\n    database:\n      conninfo: ${TARGET}\n")
    r = p.mg("status", "--env", "dev", env={"MG_DATABASE_URL": None, "TARGET": p.url})
    expect("a top-level section that is not in use cannot stop the command", r.returncode == 0, r)
    for label, top in (("no top-level section", ""), ("a top-level section that is a text", "database: ${UNUSED}\n")):
        p.write("mg.yaml", f"{top}envs:\n  dev:\n    database: {{{base}{tls}}}\n")
        r = p.mg("status", "--env", "dev", env=none)
        expect(f"{label}: the command runs without a warning", r.returncode == 0 and "WARNING" not in r.stdout, r)


run("Settings that a profile drops are named", check)
