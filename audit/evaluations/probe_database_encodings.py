import os

import psycopg
from psycopg import sql

from _harness import ADMIN_URL, database_url, run


def check(p, expect):
    p.write(
        "migrations/0001_größe.sql",
        "-- migrate: up\nCREATE TABLE a (t text);\nINSERT INTO a VALUES ('Größe');\n"
        "-- migrate: down\nDROP TABLE a;\n",
    )
    for encoding in ("SQL_ASCII", "LATIN1", "UTF8"):
        name = f"{p.db_name}_{encoding.lower()}"
        url = database_url(name)
        with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
            admin.execute(
                sql.SQL(
                    "CREATE DATABASE {} ENCODING {} LC_COLLATE 'C' LC_CTYPE 'C' TEMPLATE template0"
                ).format(sql.Identifier(name), sql.Literal(encoding))
            )
        try:
            r = p.mg("apply", url=url)
            expect(f"{encoding}: apply works", r.returncode == 0, r)
            r = p.mg("apply", url=url)
            expect(
                f"{encoding}: a second run finds nothing to do",
                "No pending migrations" in r.stdout,
                r,
            )
            r = p.mg("list", url=url)
            expect(
                f"{encoding}: the name comes back",
                "| applied    | größe" in r.stdout,
                r,
            )
            r = p.mg("verify", url=url)
            expect(f"{encoding}: verify works", r.returncode == 0, r)
            with psycopg.connect(url, client_encoding="UTF8") as conn:
                text = conn.execute("SELECT t FROM a").fetchall()
            expect(
                f"{encoding}: the text arrived unchanged", text == [("Größe",)], text
            )
            r = p.mg("down", url=url)
            expect(f"{encoding}: down works", r.returncode == 0, r)
            if encoding == "LATIN1":
                p.migration(
                    "0002_client.sql",
                    "CREATE TABLE client AS SELECT current_setting('client_encoding') AS e;",
                )
                p.mg("apply", url=url, env={"PGCLIENTENCODING": "LATIN1"})
                with psycopg.connect(url) as conn:
                    used = conn.execute(
                        "SELECT e, (SELECT t FROM a) FROM client"
                    ).fetchall()
                expect("PGCLIENTENCODING keeps its effect", used == [("LATIN1", "Größe")], used)
                p.migration(
                    "0003_copy.sql",
                    "CREATE TABLE copied (t text);\n"
                    "SELECT lo_from_bytea(4711, '\\x636166e90a'::bytea);\n"
                    "SELECT lo_export(4711, '/tmp/probe_latin1.txt');\n"
                    "COPY copied FROM '/tmp/probe_latin1.txt';\nSELECT lo_unlink(4711);",
                )
                r = p.mg("apply", url=url)
                with psycopg.connect(url, client_encoding="UTF8") as conn:
                    copied = conn.execute("SELECT to_regclass('copied')::text").fetchall()
                    if copied == [("copied",)]:
                        copied = conn.execute("SELECT t FROM copied").fetchall()
                expect(
                    "COPY reads a file of the server in the encoding of the database",
                    copied == [("café",)],
                    r,
                )
                os.remove(p.path("migrations", "0002_client.sql"))
                os.remove(p.path("migrations", "0003_copy.sql"))
            if encoding == "UTF8":
                p.mg("apply", url=url)
                p.migration(
                    "0004_option.sql",
                    "CREATE TABLE option AS SELECT current_setting('client_encoding') AS e;",
                )
                p.mg("apply", url=database_url(name, query="options=-cclient_encoding%3DLATIN9"))
                with psycopg.connect(url) as conn:
                    used = conn.execute("SELECT e FROM option").fetchall()
                expect("an encoding in the options keeps its effect", used == [("LATIN9",)], used)
        finally:
            with psycopg.connect(ADMIN_URL, autocommit=True) as admin:
                admin.execute(
                    sql.SQL("DROP DATABASE {} WITH (FORCE)").format(
                        sql.Identifier(name)
                    )
                )


run("The encoding of the database does not matter", check)
