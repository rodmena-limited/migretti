import os

from _harness import run


def check(p, expect):
    for day in ("01", "02", "03"):
        p.migration(f"202601{day}_m{day}.sql", f"CREATE TABLE t{day} (id int);")
        if day == "01":
            p.mg("apply")
    r = p.mg("squash", "combined")
    kept = sorted(f for f in os.listdir(p.path("migrations")) if f.endswith(".sql"))
    applied = p.mg("apply")
    expect(
        "the pending SQL can still be applied after the squash command",
        applied.returncode == 0 and p.relation("t03") == "t03",
        f"squash exit={r.returncode} files={kept}\n{applied.stdout}",
    )
    created = p.mg("create", "next")
    expect("create refuses an id that sorts before the history", created.returncode != 0, created)


run("Generated ids sort after every existing migration", check)
