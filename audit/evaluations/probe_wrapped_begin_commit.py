from _harness import run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "BEGIN;\nCREATE TABLE a (id int);\nCOMMIT;",
        "BEGIN;\nDROP TABLE a;\nCOMMIT;",
    )
    r = p.mg("apply")
    applied = p.state().get("0001") == "applied"
    expect(
        "exit code, history and schema agree",
        (r.returncode == 0) == applied == (p.relation("a") == "a"),
        f"exit={r.returncode} history={p.state()} a={p.relation('a')}\n{r.stdout}",
    )


run("A migration wrapped in BEGIN and COMMIT ends in a consistent state", check)
