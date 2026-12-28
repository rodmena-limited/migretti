import time

import psycopg

from _harness import run


def check(p, expect):
    p.query("CREATE TABLE s (n int)")
    p.write("seeds/a.sql", "INSERT INTO s VALUES (1);\n")
    with psycopg.connect(p.url, autocommit=True) as holder:
        holder.execute("SELECT pg_advisory_lock(894321)")
        proc = p.start("seed")
        time.sleep(2)
        expect(
            "seeds wait while another runner holds the lock",
            proc.poll() is None and p.query("SELECT count(*) FROM s") == [(0,)],
        )
        holder.execute("SELECT pg_advisory_unlock(894321)")
        out = proc.communicate(timeout=30)[0]
    expect(
        "seeds run when the lock is free",
        proc.returncode == 0 and p.query("SELECT count(*) FROM s") == [(1,)],
        out,
    )

    p.query("TRUNCATE s")
    p.write("seeds/b.sql", "INSERT INTO s VALUES (2);\nCOMMIT;\nSELECT 1/0;\n")
    r = p.mg("seed")
    expect(
        "a seed that ends its transaction is refused before any seed runs",
        r.returncode != 0 and p.query("SELECT count(*) FROM s") == [(0,)],
        r,
    )
    p.write("seeds/b.sql", "INSERT INTO s VALUES (2);\nSELECT 1/0;\n")
    r = p.mg("seed")
    expect(
        "a failed seed leaves nothing, and the seeds before it stay",
        r.returncode != 0 and p.query("SELECT n FROM s") == [(1,)],
        r,
    )


run("Seeds run one runner at a time, each completely or not at all", check)
