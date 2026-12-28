from _harness import database_url, run


def check(p, expect):
    p.migration("0001_t.sql", "CREATE TABLE t (id int);", "DROP TABLE t;")
    p.write("mg.yaml", "history_schema: ${TENANT}\n")
    for tenant in ("tenant_a", "tenant_b"):
        url = database_url(p.db_name, query=f"options=-csearch_path%3D{tenant}")
        r = p.mg("status", url=url, env={"TENANT": tenant})
        expect(f"{tenant}: status works before the schema exists", "Pending: 1" in r.stdout, r)
        r = p.mg("apply", url=url, env={"TENANT": tenant})
        expect(
            f"{tenant}: apply creates the schema",
            r.returncode == 0
            and p.relation(f"{tenant}.t") is not None
            and p.relation(f"{tenant}._migrations") is not None,
            r,
        )
    p.write("mg.yaml", "history_schema: tenant_c\n")
    r = p.mg("apply", url=database_url(p.db_name, query="options=-csearch_path%3Dtenant_a"))
    expect(
        "a missing schema that the search_path does not name is still refused",
        r.returncode == 1 and "tenant_c" in r.stdout,
        r,
    )


run("A new tenant with its own history schema can be set up without preparation", check)
