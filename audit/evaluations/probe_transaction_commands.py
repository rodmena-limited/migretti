import threading
import time

import psycopg

from _harness import run

LEVEL = "SELECT current_setting('transaction_isolation') AS level, current_setting('transaction_read_only') AS ro"


def check(p, expect):
    p.migration(
        "0001_a.sql",
        f"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;\nCREATE TABLE a AS {LEVEL};",
        f"SET TRANSACTION ISOLATION LEVEL REPEATABLE READ;\nCREATE TABLE down_a AS {LEVEL};\nDROP TABLE a;",
    )
    p.migration("0002_b.sql", f"SET LOCAL transaction_isolation = 'repeatable read';\nCREATE TABLE b AS {LEVEL};", "DROP TABLE b;")
    r = p.mg("apply")
    levels = p.query("SELECT level FROM a UNION ALL SELECT level FROM b") if r.returncode == 0 else []
    expect("a migration can choose its isolation level", levels == [("serializable",), ("repeatable read",)], f"{r.stdout}{levels}")
    r = p.mg("rollback", "2", "--yes")
    levels = p.query("SELECT level FROM down_a") if r.returncode == 0 else []
    expect("a rollback can choose its isolation level", levels == [("repeatable read",)], f"{r.stdout}{levels}")
    p.write("seeds/one.sql", f"SET TRANSACTION ISOLATION LEVEL SERIALIZABLE;\nCREATE TABLE seeded AS {LEVEL};")
    r = p.mg("seed")
    levels = p.query("SELECT level FROM seeded") if r.returncode == 0 else []
    expect("a seed can choose its isolation level", levels == [("serializable",)], f"{r.stdout}{levels}")

    p.query("CREATE TABLE counter (n int)")
    p.query("INSERT INTO counter VALUES (1)")
    p.query(f'ALTER DATABASE "{p.db_name}" SET default_transaction_isolation = \'repeatable read\'')
    for name in ("0001_a.sql", "0002_b.sql"):
        p.migration(name, "SELECT 1;")
    p.mg("apply")
    p.migration("0003_c.sql", "LOCK TABLE counter IN ACCESS EXCLUSIVE MODE;\nUPDATE counter SET n = n + 10;")
    result = {}
    with psycopg.connect(p.url) as writer:
        writer.execute("UPDATE counter SET n = 2")
        thread = threading.Thread(target=lambda: result.update(r=p.mg("apply")))
        thread.start()
        for _ in range(200):
            waiting = p.query("SELECT 1 FROM pg_locks WHERE NOT granted AND relation = 'counter'::regclass")
            if waiting:
                break
            time.sleep(0.05)
        writer.commit()
    thread.join(60)
    expect("control: the migration waited for the other writer", bool(waiting), waiting)
    expect(
        "a migration sees the rows that were committed before it got its lock",
        result["r"].returncode == 0 and p.query("SELECT n FROM counter") == [(12,)],
        result["r"],
    )


run("The SQL of a migration is the first statement of its transaction", check)
