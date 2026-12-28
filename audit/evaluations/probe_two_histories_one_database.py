from _harness import project, run


def check(p, expect):
    p.query("CREATE SCHEMA guest")
    p.migration("0001_host.sql", "CREATE TABLE host_t (id int);")
    r = p.mg("apply")
    expect("host project applies in public", r.returncode == 0, r)
    with project() as q:
        q.migration("0001_guest.sql", "CREATE TABLE guest_t (id int);")
        for path in ("guest,public", "guest"):
            url = p.url + ("&" if "?" in p.url else "?")
            url += "options=-csearch_path%3D" + path.replace(",", "%2C")
            before = q.mg("list", url=url)
            wanted = "pending" if path == "guest,public" else "applied"
            expect(
                f"search_path={path}: list shows its own history",
                f"| {wanted}" in before.stdout,
                before,
            )
            r = q.mg("apply", url=url)
            expect(f"search_path={path}: apply succeeds", r.returncode == 0, r)
        expect("the second project has its table", p.relation("guest.guest_t"))
    rows = p.query("SELECT name FROM public._migrations")
    expect("the host history is unchanged", rows == [("host",)], rows)


run("Two projects keep separate histories in one database", check)
