from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    p.write(
        "mg.yaml",
        f"# old: ${{PROBE_REMOVED}}\nenvs:\n  dev:\n    database:\n      conninfo: {p.url}\n"
        "  prod:\n    database:\n      host: db.invalid\n      password: ${PROBE_PROD_PASSWORD}\n",
    )
    r = p.mg("status", "--env", "dev", env={"MG_DATABASE_URL": None})
    expect("dev works without the production secret", r.returncode == 0, r)
    r = p.mg("status", "--env", "prod", env={"MG_DATABASE_URL": None})
    expect("prod still names its unset variable", r.returncode != 0 and "PROBE_PROD_PASSWORD" in r.stdout, r)
    r = p.mg("status", "--env", "prod")
    expect("MG_DATABASE_URL makes the variables of the profile unnecessary", r.returncode == 0, r)


run("Only variables of the selected profile must be set", check)
