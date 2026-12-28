import subprocess
import sys

import psycopg
from psycopg import sql

from _harness import ADMIN_URL, database_url, run

PROGRAM = """
import os, sys
from migretti.core import apply_migrations
for directory in sys.argv[1:]:
    if directory == "env":
        os.environ["MG_ENV"] = "special"
        continue
    os.chdir(directory)
    apply_migrations()
print("SECRET", os.environ.get("SECRET"))
"""


def check(p, expect):
    other = f"{p.db_name}_b"
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(other)))
    url_b = database_url(other)

    def tables(url):
        with psycopg.connect(url) as conn:
            rows = conn.execute(
                "SELECT relname FROM pg_class WHERE relname ~ '^from_' AND relkind = 'r' ORDER BY 1"
            ).fetchall()
        return [row[0] for row in rows]

    def program(*directories):
        return subprocess.run(
            [sys.executable, "-c", PROGRAM, *[d if d == "env" else p.path(d) for d in directories]],
            cwd=p.root,
            env=p.environ(extra={"MG_DATABASE_URL": None}),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=60,
        )

    def project(name, files):
        p.write(f"{name}/.git/HEAD", "")
        p.write(f"{name}/migrations/000{ord(name) - 96}_{name}.sql", f"-- migrate: up\nCREATE TABLE from_{name} (id int);\n")
        for path, content in files.items():
            p.write(f"{name}/{path}", content)

    try:
        project("a", {".env": f"MG_DATABASE_URL={p.url}\nSECRET=kept\nDATABASE_URL={p.url}\n"})
        project("b", {"mg.yaml": f"database:\n  conninfo: {url_b}\n"})
        r = program("a", "b")
        expect(
            "a project with mg.yaml does not use the .env of the project before it",
            r.returncode == 0 and tables(p.url) == ["from_a"] and tables(url_b) == ["from_b"],
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )
        expect("variables of the program itself stay", "SECRET kept" in r.stdout, r)

        project("c", {"mg.yaml": "database:\n  conninfo: ${DATABASE_URL}\n", ".env": f"DATABASE_URL={url_b}\n"})
        r = program("a", "c")
        expect(
            "the .env of the second project wins over the one of the first",
            r.returncode == 0 and "from_c" in tables(url_b) and "from_c" not in tables(p.url),
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )

        project("d", {"mg.yaml": "lock_id: 7\n"})
        r = program("a", "d")
        expect(
            "a project without a database of its own still uses the variable of the process",
            r.returncode == 0 and "from_d" in tables(p.url),
            r,
        )

        project("e", {".env": f"MG_DATABASE_URL={p.url}\nMG_ENV=special\n", "mg.yaml": "envs:\n  special: {}\n"})
        project(
            "f",
            {"mg.yaml": f"database:\n  conninfo: {p.url}\nenvs:\n  special:\n    database:\n      conninfo: {url_b}\n"},
        )
        r = program("e", "f")
        expect(
            "the profile of the first project is not used for the second",
            r.returncode == 0 and "from_f" in tables(p.url) and "from_f" not in tables(url_b),
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )
        project(
            "g",
            {"mg.yaml": f"database:\n  conninfo: {p.url}\nenvs:\n  special:\n    database:\n      conninfo: {url_b}\n"},
        )
        r = program("e", "env", "g")
        expect(
            "a profile that the program sets again is used",
            r.returncode == 0 and "from_g" in tables(url_b) and "from_g" not in tables(p.url),
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )

        p.write("e/inner/.env", f"MG_DATABASE_URL={url_b}\n")
        p.write("e/inner/mg.yaml", "envs:\n  special: {}\n")
        p.write("e/inner/migrations/0008_h.sql", "-- migrate: up\nCREATE TABLE from_h (id int);\n")
        r = program("e", "e/inner")
        expect(
            "a nearer .env wins although the outer one was loaded first",
            r.returncode == 0 and "from_h" in tables(url_b) and "from_h" not in tables(p.url),
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )
    finally:
        with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(other)))


run("Two projects in one process keep their own databases", check)
