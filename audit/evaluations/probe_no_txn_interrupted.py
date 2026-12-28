import signal
import time

from _harness import project, run

HEADER = "-- migrate: no-transaction"


def interrupt(p, sig):
    p.migration(
        "0001_a.sql",
        "CREATE TABLE a (id int);\nSELECT pg_sleep(60);",
        header=HEADER,
    )
    proc = p.start("apply")
    deadline = time.time() + 20
    while time.time() < deadline and p.relation("a") is None:
        time.sleep(0.1)
    time.sleep(0.5)
    proc.send_signal(sig)
    proc.wait(timeout=30)
    p.query(
        "SELECT pg_terminate_backend(pid) FROM pg_stat_activity "
        "WHERE datname = current_database() AND pid <> pg_backend_pid()"
    )
    return p.mg("apply", timeout=30)


def check(p, expect):
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGKILL):
        with project() as q:
            try:
                r = interrupt(q, sig)
            except Exception as e:
                expect(f"{sig.name}: next apply is blocked as dirty", False, repr(e))
                continue
            expect(f"{sig.name}: next apply is blocked as dirty", "DIRTY" in r.stdout, r)


run("A runner that dies inside a non-transactional migration leaves a dirty mark", check)
