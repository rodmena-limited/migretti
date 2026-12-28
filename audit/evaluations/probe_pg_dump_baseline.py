from _harness import run

BASELINE = """SET statement_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
CREATE TABLE public.users (id integer NOT NULL, name text);
ALTER TABLE ONLY public.users ADD CONSTRAINT users_pkey PRIMARY KEY (id);"""


def check(p, expect):
    p.migration("0001_baseline.sql", BASELINE, "DROP TABLE public.users;")
    p.migration("0002_next.sql", "ALTER TABLE users ADD email text;")
    r = p.mg("apply")
    expect("a pg_dump baseline applies", r.returncode == 0, r)
    expect("both migrations are recorded", list(p.state().values()) == ["applied"] * 2)


run("A baseline made with pg_dump --schema-only can be applied", check)
