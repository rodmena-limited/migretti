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
    elif action == "cd":
        os.chdir(value)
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

    def step(text):
        action, _, value = text.partition("=")
        if action == "cd":
            return f"cd={p.path(value)}"
        return text if value else p.path(text)

    def program(*directories):
        return subprocess.run(
            [sys.executable, "-c", PROGRAM, *map(step, directories)],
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
        r = program("a", f"set=MG_DATABASE_URL={url_b}", "i")
        expect(
            "a database that the program sets is used without a question",
            r.returncode == 0 and "from_i" in tables(url_b),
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

        project("m", {".env": f"MG_DB_HOST=other.invalid\nMG_DB_NAME=x\nPG_POOL_SIZE=5\nMG_LOCK_ID=77\nEMPTY=\nPGHOST=\nMG_ENV=production\nMG_DATABASE_URL={p.url}\n", "mg.yaml": "envs:\n  production: {}\n"})
        project("n", {"mg.yaml": f"database:\n  conninfo: {url_b}\nenvs:\n  staging: {{}}\n  production:\n    database:\n      conninfo: {url_b}\n"})
        r = program("m", "unset=MG_DATABASE_URL", "unset=MG_ENV", "n")
        expect(
            "variables that a conninfo makes useless and a lock id do not stop a project",
            r.returncode == 0 and "from_n" in tables(url_b),
            r,
        )
        expect("a lock id of another project gives a warning", "change the lock id" in r.stdout, r)
        project("o", {"mg.yaml": f"database:\n  conninfo: postgresql://other.invalid/x\nenvs:\n  production:\n    database:\n      conninfo: postgresql://other.invalid/y\n  staging:\n    database:\n      conninfo: {url_b}\n"})
        r = program("m", "unset=MG_DATABASE_URL", "cd=o", "mg=--env staging apply")
        expect(
            "a profile that the caller names is used although the first project has one too",
            r.returncode == 0 and "from_o" in tables(url_b),
            r,
        )
        r = program("m", "unset=MG_DATABASE_URL", "o")
        expect("without it the profile of the first project stops the call", stopped(r, "MG_ENV", "m/.env"), r)

        project("q", {".env": f"HOST_AND_NAME={url_b.split('@')[1]}\nLOGIN=postgresql://{url_b.split('//')[1].split('@')[0]}\nMG_DATABASE_URL=${{LOGIN}}@${{HOST_AND_NAME}}\n"})
        os.makedirs(p.path("q", "service"))
        p.write(f"q/service/migrations/{next(numbers):04d}_q.sql", "-- migrate: up\nCREATE TABLE from_q_service (id int);\n")
        r = program("q", "q/service")
        expect(
            "a subdirectory with the same .env and references in it runs",
            r.returncode == 0 and {"from_q", "from_q_service"} <= set(tables(url_b)),
            r,
        )
        base, mark, query = p.url.partition("?")
        host, name_a = base.rsplit("/", 1)
        project("r", {".env": f"DB_NAME={name_a}\nMG_DATABASE_URL={host}/${{DB_NAME}}{mark}{query}\n"})
        project("s", {".env": f"DB_NAME={other}\nMG_DATABASE_URL={host}/${{DB_NAME}}{mark}{query}\n"})
        r = program("r", "unset=MG_DATABASE_URL", "s")
        expect(
            "a variable that fills the .env of the second project stops it",
            stopped(r, "DB_NAME", "r/.env") and "from_s" not in tables(p.url),
            r,
        )
        project("t", {"mg.yaml": "database:\n  host: other.invalid\n  dbname: x\n  password: ${NOT_SET}\n"})
        r = program("a", "t")
        expect(
            "a project with a database and an open password is not moved to another database",
            stopped(r, "MG_DATABASE_URL", "a/.env") and "from_t" not in tables(p.url),
            r,
        )
        project("v", {".env": f"MG_DATABASE_URL={p.url}\nMG_ENV=dev\n", "mg.yaml": "envs:\n  production: {}\n  dev: {}\n"})
        project("u", {".env": f"MG_DATABASE_URL={p.url}\nMG_ENV=production\n", "mg.yaml": "envs:\n  production: {}\n  dev: {}\n"})
        r = program("v", "u")
        expect(
            "the question for production is not lost",
            stopped(r, "MG_ENV", "v/.env") and "from_u" not in tables(p.url),
            r,
        )
        r = program("u", "v")
        expect("a question too many is no reason to stop", r.returncode == 0 and "from_v" in tables(p.url), r)
        project("w", {".env": f"MG_DATABASE_URL={p.url}\nHISTORY=one\n", "mg.yaml": "history_schema: ${HISTORY}\n"})
        project("x", {".env": f"MG_DATABASE_URL={p.url}\nHISTORY=two\n", "mg.yaml": "history_schema: ${HISTORY}\n"})
        with psycopg.connect(p.url, autocommit=True) as conn:
            conn.execute("CREATE SCHEMA one")
            conn.execute("CREATE SCHEMA two")
        r = program("w", "x")
        expect(
            "the history of the first project is not used for the second one",
            stopped(r, "HISTORY", "w/.env") and "from_x" not in tables(p.url),
            r,
        )

        shared = "history_schema: ${HISTORY}\nenvs:\n  production: {}\n  dev: {}\n"
        project("host", {".env": f"MG_DATABASE_URL={p.url}\nMG_ENV=dev\nHISTORY=one\nLOCK=9\n", "mg.yaml": shared})
        project("live", {".env": "MG_ENV=production\n", "mg.yaml": shared})
        project("apart", {".env": "HISTORY=two\n", "mg.yaml": shared})
        project("guest", {"mg.yaml": shared + "lock_id: ${LOCK}\n"})
        r = program("host", "live")
        expect("a project without a database keeps its question for production", stopped(r, "MG_ENV", "host/.env"), r)
        r = program("host", "apart")
        expect("a project without a database keeps its history", stopped(r, "HISTORY", "host/.env"), r)
        r = program("host", f"set=MG_DATABASE_URL={p.url}", "guest")
        expect(
            "a history and a lock id that only the first project fills do not stop a project",
            r.returncode == 0 and "from_guest" in tables(p.url),
            r,
        )

        project("slow", {".env": f"MG_DATABASE_URL={p.url}\nPGOPTIONS=-c statement_timeout=0\n"})
        project("path", {".env": f"MG_DATABASE_URL={p.url}\nPGOPTIONS=-c search_path=two\n"})
        project("plain", {".env": f"MG_DATABASE_URL={p.url}\n"})
        r = program("slow", "plain")
        expect("options without a search_path do not stop a project", r.returncode == 0 and "from_plain" in tables(p.url), r)
        r = program("path", "plain")
        expect("a search_path of the first project stops the second one", stopped(r, "PGOPTIONS", "path/.env"), r)

        project("hooked", {".env": "MG_ENV=dev\n", "mg.yaml": f"hooks:\n  pre_apply: rm .env\ndatabase:\n  conninfo: postgresql://other.invalid/x\nenvs:\n  dev:\n    database:\n      conninfo: {p.url}\n"})
        r = program("slow", "unset=MG_DATABASE_URL", "hooked")
        expect(
            "a hook that removes the .env file of the second project does not stop it",
            r.returncode == 0 and "from_hooked" in tables(p.url) and not os.path.exists(p.path("hooked", ".env")),
            r,
        )
        project("sync", {".env": f"MG_DATABASE_URL={p.url}\nDATABASE_URL={url_b}\n", "mg.yaml": "hooks:\n  pre_apply: touch ran ${DATABASE_URL}\n"})
        r = program("a", "sync")
        expect(
            "a hook does not get a variable of the first project",
            stopped(r, "DATABASE_URL", "a/.env") and not os.path.exists(p.path("sync", "ran")),
            r,
        )

        project("backup", {"mg.yaml": f"database:\n  conninfo: {url_b}\nhooks:\n  pre_apply: touch ran ${{MG_DATABASE_URL}}\n"})
        r = program("a", "backup")
        expect(
            "a hook that refers to the URL of the first project does not select its database",
            stopped(r, "MG_DATABASE_URL", "a/.env") and "from_backup" not in tables(p.url) and not os.path.exists(p.path("backup", "ran")),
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
