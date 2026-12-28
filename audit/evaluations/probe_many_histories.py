import time

from _harness import run

HISTORIES = 400


def check(p, expect):
    p.query(
        f"""
        DO $$
        BEGIN
            FOR i IN 1..{HISTORIES} LOOP
                EXECUTE format('CREATE SCHEMA other_%s', i);
                EXECUTE format('CREATE TABLE other_%s._migrations (id varchar(26) PRIMARY KEY, '
                    'name varchar(255), applied_at timestamptz DEFAULT now(), checksum varchar(64), '
                    'status varchar(20) DEFAULT ''applied'')', i);
                EXECUTE format('INSERT INTO other_%s._migrations (id, name, checksum) '
                    'SELECT lpad(g::text, 4, ''0''), ''x'', md5(g::text) FROM generate_series(1, 100) g', i);
            END LOOP;
        END $$
        """
    )
    for number in range(1, 151):
        p.migration(f"{number:04d}_m.sql", "SELECT 1;")
    p.migration("9_odd.sql", "SELECT 1;")
    p.write("mg.yaml", "history_schema: app\n")
    times = []
    for _ in range(3):
        start = time.monotonic()
        r = p.mg("status")
        times.append(time.monotonic() - start)
    seconds = min(times)
    expect(f"status searches {HISTORIES} histories in less than 3 seconds, best of three runs", r.returncode == 0 and seconds < 3, f"{seconds:.1f} s")
    expect("a warning about the files appears at most twice", r.stdout.count("WARNING") <= 2, r.stdout.count("WARNING"))


run("The search for another history stays fast", check)
