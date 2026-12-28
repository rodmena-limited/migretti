import os
from urllib.parse import urlsplit

from _harness import run, tls_settings


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    path = p.path(".env")
    cases = {
        "text that is not UTF-8": b"# caf\xe9\nX=1\n",
        "UTF-16 without a mark": "X=1\n".encode("utf-16-le"),
    }
    if os.geteuid() != 0:
        cases["no permission"] = b"X=1\n"
    for label, content in cases.items():
        with open(path, "wb") as f:
            f.write(content)
        if label == "no permission":
            os.chmod(path, 0)

        r = p.mg("apply")
        expect(
            f"{label}: apply runs with MG_DATABASE_URL and names the file",
            r.returncode == 0 and p.relation("a") == "a" and path in r.stdout,
            r,
        )
        p.mg("down")

        p.write(
            "mg.yaml",
            "database:\n  host: 127.0.0.1\n  port: 1\nhooks:\n  pre_apply: touch hook-ran\n",
        )
        r = p.mg("apply", env={"MG_DATABASE_URL": None})
        expect(
            f"{label}: apply without MG_DATABASE_URL stops before it does anything",
            r.returncode == 1
            and f"Cannot read {path}" in r.stdout
            and "MG_DATABASE_URL" in r.stdout
            and "connection" not in r.stdout
            and not os.path.exists(p.path("hook-ran")),
            r,
        )
        os.remove(p.path("mg.yaml"))

        r = p.mg("create", "new table", env={"MG_DATABASE_URL": None})
        created = [
            f for f in os.listdir(p.path("migrations")) if f.endswith("_new_table.sql")
        ]
        expect(f"{label}: create works", r.returncode == 0 and len(created) == 1, r)
        for name in created:
            os.remove(p.path("migrations", name))
        os.remove(path)

    with open(path, "wb") as f:
        f.write(b"# caf\xe9\nMG_ENV=app\n")
    p.write("mg.yaml", "database:\n  conninfo: ${TARGET}\n")
    r = p.mg("apply", env={"MG_DATABASE_URL": None, "TARGET": p.url})
    expect(
        "a database that the caller names through a variable of mg.yaml is enough",
        r.returncode == 0 and f"Cannot read {path}" in r.stdout and "MG_ENV" in r.stdout and p.relation("a") == "a",
        r,
    )
    p.mg("down")
    r = p.mg("apply", env={"MG_DATABASE_URL": None})
    expect("without that variable the command stops", r.returncode == 1 and p.relation("a") is None, r)
    parts = urlsplit(p.url)
    tls = "".join(f"  {key}: '{value}'\n" for key, value in tls_settings().items())
    p.write(
        "mg.yaml",
        f"database:\n  host: {parts.hostname}\n  port: {parts.port}\n  user: {parts.username}\n"
        f"  password: {parts.password}\n  dbname: ${{TARGET}}\n{tls}",
    )
    half = {"MG_DATABASE_URL": None, "MG_DB_NAME": p.db_name}
    r = p.mg("apply", env=half)
    expect(
        "a name without the host of its server is not enough",
        r.returncode == 1 and "Make the file readable" in r.stdout and p.relation("a") is None,
        r,
    )
    with open(p.path("mg.yaml"), encoding="utf-8") as f:
        fixed = f.read().replace("${TARGET}", "postgres")
    p.write("mg.yaml", fixed)
    r = p.mg("apply", env={**half, "MG_DB_HOST": parts.hostname})
    expect("a name and a host are enough", r.returncode == 0 and p.relation("a") == "a", r)
    p.mg("down", env={**half, "MG_DB_HOST": parts.hostname})
    p.write("mg.yaml", "hooks:\n  pre_apply: touch hook-ran\nenvs:\n  app:\n    history_schema: app_history\n")
    r = p.mg("apply")
    expect(
        "a file that may select a profile with its own history stops the command",
        r.returncode == 1
        and "MG_ENV" in r.stdout
        and p.relation("a") is None
        and not os.path.exists(p.path("hook-ran")),
        r,
    )
    r = p.mg("apply", env={"MG_ENV": "app"})
    expect("a profile named by the caller is used", r.returncode == 0 and p.relation("app_history._migrations"), r)
    p.mg("down", env={"MG_ENV": "app"})
    p.write("mg.yaml", "database:\n  conninfo: ${DEV}\nenvs:\n  live:\n    database:\n      conninfo: ${LIVE}\n")
    dev = {"MG_DATABASE_URL": None, "DEV": p.url}
    r = p.mg("apply", env={**dev, "LIVE": "postgresql://other.invalid/x"})
    expect(
        "a file that may select a profile with another database stops the command",
        r.returncode == 1 and "MG_ENV" in r.stdout and p.relation("a") is None,
        r,
    )
    r = p.mg("apply", env=dev)
    expect(
        "a profile with a variable that is not set stops the command",
        r.returncode == 1 and "MG_ENV" in r.stdout and p.relation("a") is None,
        r,
    )
    p.write("mg.yaml", "database:\n  conninfo: ${DEV}\nenvs:\n  live:\n    database:\n      host: other.invalid\n      dbname: x\n")
    r = p.mg("apply", env=dev)
    expect(
        "a profile with a fixed database stops the command",
        r.returncode == 1 and "MG_ENV" in r.stdout and p.relation("a") is None,
        r,
    )
    r = p.mg("status")
    expect("with MG_DATABASE_URL the profiles make no difference", r.returncode == 0, r)
    r = p.mg("apply", env={**dev, "MG_ENV": "default"})
    expect("the value default allows it", r.returncode == 0 and p.relation("a") == "a", r)
    p.mg("down", env={**dev, "MG_ENV": "default"})
    p.write("mg.yaml", "history_schema: h\ndatabase:\n  conninfo: ${DEV}\nenvs:\n  live:\n    history_schema: h\n    database:\n      conninfo: ${DEV}\n  empty: {}\n")
    p.query("CREATE SCHEMA h")
    r = p.mg("apply", env=dev)
    expect("profiles with the same database and history do not stop it", r.returncode == 0 and p.relation("a") == "a", r)
    p.mg("down", env=dev)
    p.write("mg.yaml", "database:\n  conninfo: postgresql://other.invalid/x\n")
    r = p.mg("apply", env={"MG_DATABASE_URL": None, "MG_DB_HOST": parts.hostname, "MG_DB_NAME": p.db_name})
    expect(
        "a host and a name are not enough if mg.yaml has a conninfo",
        r.returncode == 1 and "Make the file readable" in r.stdout,
        r,
    )
    os.remove(p.path("mg.yaml"))
    os.remove(path)

    if os.geteuid() != 0:
        os.makedirs(p.path("closed"))
        p.write("closed/env", "X=1\n")
        os.symlink(p.path("closed", "env"), path)
        os.chmod(p.path("closed"), 0)
        r = p.mg("status", env={"MG_DATABASE_URL": None})
        expect("a link to a file in a closed directory is reported", r.returncode == 1 and path in r.stdout, r)
        os.chmod(p.path("closed"), 0o700)
        os.remove(path)

    p.write(".env", f"MG_DATABASE_URL={p.url}\n")
    r = p.mg("apply", env={"MG_DATABASE_URL": None})
    expect(
        "a readable .env is still used", r.returncode == 0 and p.relation("a") == "a", r
    )
    p.mg("down")

    unreadable = b"# caf\xe9\nMG_DATABASE_URL=postgresql://other.invalid/x\n"
    p.write(
        "service/migrations/0001_a.sql", "-- migrate: up\nCREATE TABLE a (id int);\n"
    )
    nearer = p.path("service", ".env")
    with open(nearer, "wb") as f:
        f.write(unreadable)
    r = p.mg("apply", env={"MG_DATABASE_URL": None}, cwd=p.path("service"))
    expect(
        "an outer .env does not replace a nearer one that cannot be read",
        r.returncode == 1
        and f"Cannot read {nearer}" in r.stdout
        and p.relation("a") is None,
        r,
    )
    p.write("service/.env", f"MG_DATABASE_URL={p.url}\n")
    with open(path, "wb") as f:
        f.write(unreadable)
    r = p.mg("apply", env={"MG_DATABASE_URL": None}, cwd=p.path("service"))
    expect(
        "a nearer .env that names the database is enough",
        r.returncode == 0
        and f"Cannot read {path}" in r.stdout
        and p.relation("a") == "a",
        r,
    )


run("An unreadable .env stops a command only if the database is in doubt", check)
