from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    r = p.mg("apply", env={"MG_LOCK_ID": "89432l"})
    expect("an invalid MG_LOCK_ID is an error", r.returncode != 0, r)
    p.write("mg.yaml", "lock_id: \"not a number\"\n")
    r = p.mg("apply")
    expect("an invalid lock_id is an error", r.returncode != 0, r)
    p.write("mg.yaml", "lock_id: ${PROBE_LOCK}\n")
    r = p.mg("apply", env={"PROBE_LOCK": "77"})
    expect("a lock id from the environment is accepted", r.returncode == 0 and "Invalid" not in r.stdout, r)


run("A wrong lock id never weakens mutual exclusion silently", check)
