import os
import threading
import time

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);", "DROP TABLE a;")
    p.write("mg.yaml", "database:\n  host: 127.0.0.1\n  port: 1\n")
    path = p.path(".env")
    os.mkfifo(path)
    writes = []
    stop = threading.Event()

    def writer():
        while not stop.is_set():
            with open(path, "w") as f:
                if stop.is_set():
                    return
                f.write(f"MG_DATABASE_URL={p.url}\n")
                writes.append(1)
            time.sleep(0.05)

    thread = threading.Thread(target=writer, daemon=True)
    thread.start()
    r = p.mg("apply", env={"MG_DATABASE_URL": None}, timeout=40)
    expect("a .env that is a named pipe is read", r.returncode == 0 and p.relation("a") == "a", r)
    expect("one command reads it once", len(writes) == 1, len(writes))
    stop.set()
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    thread.join(5)
    os.close(fd)

    p.write("mg.yaml", f"database:\n  conninfo: {p.url}\n")

    def close_without_data():
        with open(path, "w"):
            time.sleep(0.2)

    thread = threading.Thread(target=close_without_data, daemon=True)
    thread.start()
    r = p.mg("status", env={"MG_DATABASE_URL": None}, timeout=40)
    thread.join(5)
    expect(
        "a pipe that is closed without data stops the command",
        r.returncode == 1 and f"Cannot read {path}" in r.stdout and "without data" in r.stdout,
        r,
    )
    p.write("mg.yaml", "database:\n  host: 127.0.0.1\n  port: 1\n")

    start = time.monotonic()
    r = p.mg("status", env={"MG_DATABASE_URL": None}, timeout=40)
    seconds = time.monotonic() - start
    expect(
        "a pipe that nobody writes to stops the command after about 10 seconds",
        r.returncode == 1 and f"Cannot read {path}" in r.stdout and 9 < seconds < 20,
        f"{seconds:.1f} s\n{r.stdout}",
    )
    r = p.mg("status", timeout=40)
    expect("with MG_DATABASE_URL the command continues", r.returncode == 0 and path in r.stdout, r)


run("A .env that is a named pipe is used", check)
