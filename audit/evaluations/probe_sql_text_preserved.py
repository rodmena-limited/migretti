from _harness import run

VALUE = "a\u2028b\u2029c\x0cd\x85e\x1cf"


def check(p, expect):
    p.migration("0001_a.sql", f"CREATE TABLE a AS SELECT '{VALUE}'::text AS v;")
    r = p.mg("apply")
    stored = p.query("SELECT v FROM a")[0][0]
    expect("the literal arrives unchanged", stored == VALUE, f"{stored!r}\n{r.stdout}")


run("String literals reach the server unchanged", check)
