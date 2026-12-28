from _harness import run

HEADER = "-- migrate: no-transaction"


def check(p, expect):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nBEGIN;\nSELECT 1/0;\nCOMMIT;",
        header=HEADER,
    )
    r = p.mg("apply")
    expect("the apply fails", r.returncode != 0, r)
    expect("the real error is shown", "division by zero" in r.stdout)
    again = p.mg("apply")
    expect("the next apply is blocked as dirty", "DIRTY" in again.stdout, again)
    r = p.mg("verify")
    expect("verify names the unfinished migration", "did not finish" in r.stdout, r)
    fixed = p.mg("fix", "0001", "--remove")
    expect("mg fix releases the block", fixed.returncode == 0, fixed)
    p.migration("0001_a.sql", "CREATE TABLE IF NOT EXISTS a (id int);", header=HEADER)
    r = p.mg("apply")
    expect("work resumes after the fix", r.returncode == 0, r)


run("A partial non-transactional failure blocks later applies until fixed", check)
