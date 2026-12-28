from _harness import run


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "BEGIN;\nCREATE TABLE a (id int);",
        header="-- migrate: no-transaction",
    )
    r = p.mg("apply")
    durable = p.relation("a") == "a" and p.state().get("0001") == "applied"
    expect(
        "exit 0 is reported only for durable work",
        r.returncode != 0 or durable,
        f"exit={r.returncode} durable={durable}\n{r.stdout}",
    )


run("A reported success is durable", check)
