import itertools
import os
import shutil
import subprocess
import sys

import psycopg
from psycopg import sql

from _harness import ADMIN_URL, database_url, run

PROGRAM = """
import os, sys
from migretti.__main__ import main
from migretti.core import apply_migrations
for step in sys.argv[1:]:
    action, _, value = step.partition("=")
    if action == "set":
        name, _, content = value.partition("=")
        os.environ[name] = content
    elif action == "unset":
        os.environ.pop(value)
    elif action == "mg":
        sys.argv = ["mg", *value.split()]
        main()
    else:
        os.chdir(step)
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
            [sys.executable, "-c", PROGRAM, *[d if "=" in d else p.path(d) for d in directories]],
            cwd=p.root,
            env=p.environ(extra={"MG_DATABASE_URL": None}),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=60,
        )

    numbers = itertools.count(1)

    def project(name, files):
        p.write(f"{name}/.git/HEAD", "")
        p.write(f"{name}/migrations/{next(numbers):04d}_{name.replace('/', '_')}.sql", f"-- migrate: up\nCREATE TABLE from_{name.replace('/', '_')} (id int);\n")
        for path, content in files.items():
            p.write(f"{name}/{path}", content)

    def stopped(r, name, origin):
        return r.returncode != 0 and "SECRET" not in r.stdout and name in r.stdout and p.path(origin) in r.stdout

    try:
        project("a", {".env": f"MG_DATABASE_URL={p.url}\nSECRET=kept\nDATABASE_URL={p.url}\n"})
        project("b", {"mg.yaml": f"database:\n  conninfo: {url_b}\n"})
        r = program("a", "b")
        expect(
            "a project with a database in mg.yaml does not run in the database of the project before it",
            stopped(r, "MG_DATABASE_URL", "a/.env") and tables(p.url) == ["from_a"] and tables(url_b) == [],
            f"{r.stdout}\nA: {tables(p.url)} B: {tables(url_b)}",
        )
        r = program("a", "unset=MG_DATABASE_URL", "b")
        expect(
            "it runs in its own database when the program removes the variable",
            r.returncode == 0 and "SECRET kept" in r.stdout and tables(url_b) == ["from_b"],
            f"{r.stdout}\nB: {tables(url_b)}",
        )

        project("c", {"mg.yaml": "database:\n  conninfo: ${DATABASE_URL}\n", ".env": f"DATABASE_URL={url_b}\n"})
        project("i", {"mg.yaml": "database:\n  conninfo: ${DATABASE_URL}\n", ".env": f"DATABASE_URL={p.url}\n"})
        r = program("i", "c")
        expect(
            "a variable of mg.yaml from the first project stops the second one",
            stopped(r, "DATABASE_URL", "i/.env") and "from_c" not in tables(p.url),
            r,
        )
        r = program("a", f"set=MG_DATABASE_URL={url_b}", "c")
        expect(
            "a database that the program sets is used without a question",
            r.returncode == 0 and "from_c" in tables(url_b) and "from_c" not in tables(p.url),
            r,
        )

        project("d", {"mg.yaml": "lock_id: 7\n"})
        r = program("a", "d")
        expect(
            "a project without a database of its own uses the variable of the process",
            r.returncode == 0 and "from_d" in tables(p.url),
            r,
        )
        project("j", {"mg.yaml": "database:\n  conninfo: ${DATABASE_URL}\n"})
        r = program("a", "unset=MG_DATABASE_URL", "j")
        expect(
            "a reference that only the first project can fill is filled",
            r.returncode == 0 and "from_j" in tables(p.url),
            r,
        )
        project("k", {".env": f"MG_DATABASE_URL={p.url}\nSECRET=other\n"})
        r = program("a", "k", "a")
        expect(
            "two projects with the same database run one after the other",
            r.returncode == 0 and "from_k" in tables(p.url) and "SECRET kept" in r.stdout,
            r,
        )

        project("e", {".env": f"MG_DATABASE_URL={p.url}\nMG_ENV=production\n", "mg.yaml": "envs:\n  production: {}\n"})
        project("f", {"mg.yaml": "envs:\n  production: {}\n"})
        r = program("e", "f", "mg=down")
        expect(
            "a command for the database of a production project still asks",
            r.returncode != 0 and "Are you sure" in r.stdout and "from_f" in tables(p.url),
            r,
        )
        project("g", {"mg.yaml": f"database:\n  conninfo: {url_b}\nenvs:\n  production: {{}}\n"})
        r = program("e", "unset=MG_DATABASE_URL", "g")
        expect(
            "the profile of the first project does not decide for a project with a database",
            stopped(r, "MG_ENV", "e/.env") and "from_g" not in tables(url_b),
            r,
        )

        if os.geteuid() != 0:
            project("h", {".env": f"MG_DATABASE_URL={url_b}\n"})
            os.chmod(p.path("h", ".env"), 0)
            r = program("a", "h")
            expect(
                "an unreadable .env of the second project stops it",
                r.returncode != 0 and "Cannot read" in r.stdout and "from_h" not in tables(p.url),
                r,
            )
        project("e/inner", {".env": f"MG_DATABASE_URL={url_b}\n", "mg.yaml": "envs:\n  production: {}\n"})
        shutil.rmtree(p.path("e", "inner", ".git"))
        r = program("e", "e/inner")
        expect(
            "a nearer .env with another database stops the command",
            stopped(r, "MG_DATABASE_URL", "e/.env") and "from_e_inner" not in tables(p.url),
            r,
        )
    finally:
        with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
            admin.execute(sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(other)))


run("Two projects in one process never exchange their databases", check)
