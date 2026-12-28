import os

from _harness import run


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
