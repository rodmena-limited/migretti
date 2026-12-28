import tempfile

from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    with tempfile.TemporaryDirectory() as elsewhere:
        for command in ("apply", "up", "status", "verify"):
            r = p.mg(command, cwd=elsewhere)
            expect(f"mg {command} fails without migrations/", r.returncode != 0, r)
    r = p.mg("apply")
    expect("control: the right directory applies", r.returncode == 0, r)


run("Running in the wrong directory is an error, not an empty success", check)
