import os
import shutil
import signal
import subprocess
import sys
import tempfile
import uuid
from contextlib import contextmanager
from urllib.parse import parse_qsl, urlsplit, urlunsplit

import psycopg
from psycopg import sql

ADMIN_URL = os.environ.get("AUDIT_DB_URL", "")
MG = os.environ.get("MG_BIN", "mg")


def database_url(name, user=None, password=None, query=""):
    parts = urlsplit(ADMIN_URL)
    netloc = parts.netloc
    if user is not None:
        netloc = f"{user}:{password}@{netloc.rsplit('@', 1)[-1]}"
    merged = "&".join(x for x in (parts.query, query) if x)
    return urlunsplit((parts.scheme, netloc, f"/{name}", merged, ""))


def tls_settings():
    query = parse_qsl(urlsplit(ADMIN_URL).query)
    return {key: value for key, value in query if key.startswith("ssl")}


class Project:
    def __init__(self, root, db_name):
        self.root = root
        self.db_name = db_name
        self.url = database_url(db_name)
        os.makedirs(os.path.join(root, "migrations"))

    def path(self, *parts):
        return os.path.join(self.root, *parts)

    def write(self, relpath, content):
        os.makedirs(os.path.dirname(self.path(relpath)), exist_ok=True)
        with open(self.path(relpath), "w", encoding="utf-8", newline="") as f:
            f.write(content)

    def migration(self, filename, up, down="SELECT 1;", header=""):
        self.write(
            f"migrations/{filename}",
            f"{header}\n-- migrate: up\n{up}\n\n-- migrate: down\n{down}\n",
        )

    def environ(self, url=None, extra=None):
        env = {k: v for k, v in os.environ.items() if not k.startswith("MG_")}
        env["MG_DATABASE_URL"] = url or self.url
        env.update(extra or {})
        return {k: v for k, v in env.items() if v is not None}

    def mg(self, *args, **options):
        return self.run_with(MG, *args, **options)

    def run_with(
        self, command, *args, url=None, env=None, stdin="", cwd=None, timeout=90
    ):
        return subprocess.run(
            [command, *args],
            cwd=cwd or self.root,
            env=self.environ(url, env),
            input=stdin,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=False,
            timeout=timeout,
        )

    def start(self, *args, url=None, env=None):
        return subprocess.Popen(
            [MG, *args],
            cwd=self.root,
            env=self.environ(url, env),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )

    def query(self, statement, params=None):
        with psycopg.connect(self.url, autocommit=True) as conn:
            cur = conn.execute(statement, params)
            return cur.fetchall() if cur.description else None

    def relation(self, name):
        return self.query("SELECT to_regclass(%s)::text", (name,))[0][0]

    def state(self):
        out = {}
        for line in self.mg("list").stdout.splitlines():
            cells = [c.strip() for c in line.split("|")]
            if len(cells) == 3 and cells[0] != "ID":
                out[cells[0]] = cells[1]
        return out


@contextmanager
def project():
    if not ADMIN_URL:
        print("ERROR AUDIT_DB_URL is not set")
        sys.exit(2)
    name = f"mgprobe_{uuid.uuid4().hex[:12]}"
    root = tempfile.mkdtemp(prefix="mgprobe_")
    with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield Project(root, name)
    finally:
        shutil.rmtree(root, ignore_errors=True)
        with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
            admin.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(
                    sql.Identifier(name)
                )
            )


class Checks:
    def __init__(self):
        self.failed = 0

    def expect(self, label, ok, evidence=""):
        print(f"  {'ok  ' if ok else 'FAIL'} {label}")
        if hasattr(evidence, "stdout"):
            evidence = f"exit={evidence.returncode}\n{evidence.stdout}"
        for line in str(evidence).strip().splitlines()[-8:] if evidence != "" else []:
            print(f"         | {line[:200]}")
        self.failed += 0 if ok else 1


def run(claim, check):
    print(f"CLAIM {claim}")
    checks = Checks()
    try:
        with project() as p:
            check(p, checks.expect)
    except SystemExit:
        raise
    except Exception as e:
        checks.expect("probe completed", False, f"{type(e).__name__}: {e}")
    print("PASS" if not checks.failed else "FAIL")
    sys.exit(1 if checks.failed else 0)
