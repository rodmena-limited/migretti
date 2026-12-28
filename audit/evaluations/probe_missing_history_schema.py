import os

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE public.a (id int);", "DROP TABLE public.a;")
    url = p.url + ("&" if "?" in p.url else "?") + "options=-csearch_path%3Dabsent"
    for command in (["status"], ["down"], ["fix", "0001", "--remove"], ["apply"]):
        r = p.mg(*command, url=url)
        expect(f"mg {command[0]} gives no traceback", "Traceback" not in r.stdout, r)
    p.write("mg.yaml", "history_schema: absent\n")
    r = p.mg("apply", url=url)
    os.remove(p.path("mg.yaml"))
    expect("history_schema creates the schema and applies", r.returncode == 0 and p.relation("absent._migrations"), r)
    r = p.mg("list", url=url)
    expect("the history is found there afterwards", "| applied" in r.stdout, r)


run("A search_path without an existing schema is reported clearly", check)
