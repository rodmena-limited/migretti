from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "CREATE TABLE a (id int);")
    p.write("mg.yaml", "hooks:\n  pre_apply: printf %s \"${PROBE_SECRET}\" > ran\n")
    r = p.mg("apply", env={"PROBE_SECRET": "s3cr3t"})
    with open(p.path("ran"), encoding="utf-8") as f:
        expect("control: the hook received the secret", f.read() == "s3cr3t", r)
    expect("the interpolated secret is not logged", "s3cr3t" not in r.stdout, r)
    for label, hooks in (
        ("a misspelled hook name", "hooks:\n  pre-apply: touch backup\n"),
        ("a hook that is a list", "hooks:\n  pre_apply: [touch, backup]\n"),
        ("a hooks section that is a list", "hooks:\n  - pre_apply\n"),
    ):
        p.write("mg.yaml", hooks)
        r = p.mg("apply")
        expect(f"{label} is an error", r.returncode != 0, r)
    p.write("mg.yaml", "hooks:\n  pre_apply: exit 3\n")
    p.migration("0002_b.sql", "CREATE TABLE b (id int);")
    r = p.mg("apply")
    expect("a failing pre_apply hook stops the apply", r.returncode != 0 and not p.relation("b"), r)


run("Hooks never leak secrets and are never skipped silently", check)
