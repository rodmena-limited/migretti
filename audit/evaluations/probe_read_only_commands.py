from _harness import run


def check(p, expect):
    p.migration("0001_a.sql", "SELECT 1;")
    url = p.url + ("&" if "?" in p.url else "?") + "options=-cdefault_transaction_read_only%3Don"
    for stage in ("before", "after"):
        for command in ("status", "list", "head", "verify"):
            r = p.mg(command, url=url)
            expect(f"{stage} the first apply: mg {command}", r.returncode == 0, r if r.returncode else "")
        control = p.mg("apply", url=url) if stage == "before" else None
        if control:
            expect("control: apply is refused on a read-only session", control.returncode != 0, control)
            p.mg("apply")


run("status, list, head and verify work in a read-only session", check)
