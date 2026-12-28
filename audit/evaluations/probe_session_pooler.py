import os
import sys
from urllib.parse import urlsplit, urlunsplit

from _harness import run

POOLER = os.environ.get("AUDIT_POOLER_URL", "")


def check(p, expect):
    parts = urlsplit(POOLER)

    def through_pooler(options):
        return urlunsplit((parts.scheme, parts.netloc, f"/{p.db_name}", f"options={options}", ""))

    p.query("CREATE SCHEMA tenant")
    for number in (1, 2, 3):
        p.migration(
            f"000{number}_t.sql",
            f"CREATE TABLE t{number} AS SELECT '2024-07-01 00:00'::timestamptz AS at, 'ö' AS name;",
            f"DROP TABLE t{number};",
        )
    url = through_pooler("-csearch_path%3Dtenant%20-cTimeZone%3DAmerica/New_York")
    r = p.mg("apply", url=url)
    places = p.query(
        "SELECT n.nspname, c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace "
        "WHERE c.relname ~ '^t[0-9]$' ORDER BY 2"
    )
    expect(
        "every migration keeps the search_path of the connection",
        r.returncode == 0 and places == [("tenant", "t1"), ("tenant", "t2"), ("tenant", "t3")],
        places,
    )
    if places == [("tenant", "t1"), ("tenant", "t2"), ("tenant", "t3")]:
        same = p.query("SELECT (SELECT at FROM tenant.t1) = (SELECT at FROM tenant.t3)")
        expect("every migration keeps the time zone of the connection", same == [(True,)], same)
        r = p.mg("rollback", "3", "--yes", url=url)
        expect("the rollback finds the tables", r.returncode == 0 and p.relation("tenant.t1") is None, r)


if not POOLER:
    print("SKIP AUDIT_POOLER_URL is not set (PgBouncer in session mode, track_extra_parameters = search_path)")
    sys.exit(3)
run("Settings of a connection through a session pooler stay in force", check)
