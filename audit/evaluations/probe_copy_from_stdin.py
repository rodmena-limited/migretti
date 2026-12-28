from _harness import run


def check(p, expect):
    for copy in ("COPY a FROM STDIN;\n1\n\\.", "COPY a FROM STDIN;"):
        p.migration("0001_a.sql", f"CREATE TABLE a (id int);\n{copy}")
        r = p.mg("apply", timeout=40)
        expect("the apply fails without hanging", r.returncode != 0, r)
        expect("nothing is left behind", p.relation("a") is None and p.state().get("0001") == "pending")
    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    r = p.mg("apply", timeout=40)
    expect("a corrected file applies", r.returncode == 0, r)


run("COPY FROM STDIN in a migration fails cleanly", check)
