import uuid

from _harness import run, tls_settings


def check(p, expect):
    base = p.url.rsplit("@", 1)[-1]
    host, port = base.split("/")[0].split(":")
    tls = "".join(f"  {key}: '{value}'\n" for key, value in tls_settings().items())
    p.migration("0001_a.sql", "SELECT 1;")
    p.write(
        "mg.yaml",
        f"database:\n  host: {host}\n  port: {port}\n  user: ${{PROBE_USER}}\n"
        f"  password: ${{PROBE_PASSWORD}}\n  dbname: {p.db_name}\n{tls}",
    )
    for password in ("plain1", "0123", "1_000", "yes", "abc #def", "a: Secr3t", "@x", "'q\"", "*star"):
        role = f"probe_{uuid.uuid4().hex[:8]}"
        literal = password.replace("'", "''")
        p.query(f"CREATE ROLE {role} LOGIN PASSWORD '{literal}'")
        try:
            r = p.mg("status", env={"MG_DATABASE_URL": None, "PROBE_USER": role, "PROBE_PASSWORD": password})
            expect(f"password {password!r} connects", r.returncode == 0, r if r.returncode else "")
            if "Secr3t" in password:
                expect("the password is not printed", "Secr3t" not in r.stdout)
        finally:
            p.query(f"DROP ROLE {role}")


run("A password from an environment variable is used exactly as it is", check)
