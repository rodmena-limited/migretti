from urllib.parse import urlsplit

from _harness import run


def check(p, expect):
    parts = urlsplit(p.url)
    base = (
        f"host: {parts.hostname}, port: {parts.port}, user: {parts.username}, "
        f"password: {parts.password}, dbname: {p.db_name}"
    )
    tls = ", sslmode: require" if "sslmode=require" in parts.query else ""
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


run("Settings that a profile drops are named", check)
