import uuid

from _harness import database_url, run


def check(p, expect):
    role = f"probe_{uuid.uuid4().hex[:8]}"
    p.query(f"CREATE ROLE {role} LOGIN PASSWORD 'pw'")
    try:
        p.query(f"GRANT ALL ON DATABASE {p.db_name} TO {role}")
        p.query(f"GRANT ALL ON SCHEMA public TO {role}")
        url = database_url(p.db_name, role, "pw")
        p.migration("0001_schema.sql", f"CREATE SCHEMA IF NOT EXISTS {role};")
        p.migration("0002_data.sql", "CREATE TABLE IF NOT EXISTS public.n (v int);\nINSERT INTO public.n VALUES (1);")
        first = p.mg("apply", url=url)
        expect("the first apply succeeds", first.returncode == 0, first)
        second = p.mg("apply", url=url)
        rows = p.query("SELECT count(*) FROM public.n")[0][0]
        expect("the second apply finds nothing pending", "No pending" in second.stdout, second)
        expect("the data migration ran once", rows == 1, f"rows={rows}")
    finally:
        p.query(f"DROP OWNED BY {role} CASCADE")
        p.query(f"DROP ROLE {role}")


run("Creating a schema named after the role does not reset the history", check)
