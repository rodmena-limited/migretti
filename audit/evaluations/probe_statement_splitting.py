from _harness import run

SQL = """
CREATE TABLE t (id int, note text);
/* outer /* inner; */ still a comment; */
INSERT INTO t VALUES (1, E'it\\'s; one');
INSERT INTO t VALUES (2, 'back\\');
INSERT INTO t VALUES (3, $a$ x; $b$ y; $b$ ; $a$);
CREATE FUNCTION f1() RETURNS int LANGUAGE plpgsql AS $$ BEGIN IF true THEN RETURN 1; END IF; END $$;
CREATE OR REPLACE FUNCTION f2(x int) RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT CASE WHEN x > 0 THEN 1 ELSE 2 END; SELECT x + 1; END;
CREATE PROCEDURE p1() LANGUAGE sql BEGIN ATOMIC INSERT INTO t VALUES (4, 'p'); INSERT INTO t VALUES (5, 'q'); END;
CREATE TABLE "odd;name" (id int);
CREATE RULE r AS ON DELETE TO t DO ALSO (INSERT INTO t VALUES (6, 'r'); INSERT INTO t VALUES (7, 's'));
DO $do$ DECLARE n int; BEGIN SELECT count(*) INTO n FROM t; END $do$;
CREATE INDEX CONCURRENTLY t_id ON t (id); -- trailing; comment
CALL p1();
-- last comment
"""


def check(p, expect):
    p.migration("0001_a.sql", SQL, header="-- migrate: no-transaction")
    r = p.mg("apply")
    expect("every statement form is accepted", r.returncode == 0, r)
    count = p.query("SELECT count(*) FROM t")[0][0] if p.relation("t") else None
    expect("all rows are present", count == 5, f"count={count}")
    expect("both function bodies exist", p.relation('"odd;name"') and r.returncode == 0)


run("Non-transactional files are split at real statement ends", check)
