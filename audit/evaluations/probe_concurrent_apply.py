import time

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);\nINSERT INTO a VALUES (1);\nSELECT pg_sleep(1);")
    p.migration("0002_b.sql", "INSERT INTO a VALUES (2);")
    p.migration("0003_i.sql", "CREATE INDEX CONCURRENTLY i ON a (id);", header="-- migrate: no-transaction")
    began = time.time()
    procs = [p.start("apply") for _ in range(10)]
    outputs = [proc.communicate(timeout=60)[0] for proc in procs]
    codes = [proc.returncode for proc in procs]
    expect("all ten runners finish", codes == [0] * 10, f"{codes} in {time.time() - began:.1f}s")
    waited = sum("waiting" in o for o in outputs)
    expect("the lock made runners wait", waited > 0, f"waited={waited}")
    rows = p.query("SELECT id, count(*) FROM a GROUP BY id ORDER BY id")
    expect("every migration ran exactly once", rows == [(1, 1), (2, 1)], rows)
    left = p.query("SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND database = (SELECT oid FROM pg_database WHERE datname = current_database())")
    expect("the lock is released", left == [(0,)], left)


run("Concurrent runners apply each migration once and all finish", check)
