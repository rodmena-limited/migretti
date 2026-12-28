from _harness import run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nCOMMIT;\nCREATE TABLE b (id int);\nSELECT 1/0;",
    )
    r = p.mg("apply")
    expect("the apply fails", r.returncode != 0, r)
    left = [t for t in ("a", "b") if p.relation(t)]
    again = p.mg("apply")
    expect(
        "no partial change remains unless the database is marked dirty",
        not left or "DIRTY" in again.stdout,
        f"left behind: {left}\n{again.stdout}",
    )


run("A failed transactional migration leaves nothing behind", check)
