import pytest

from migretti.sql_split import (
    has_statements,
    split_statements,
    transaction_command,
    transactional_script,
)


def texts(sql):
    return [s.text for s in split_statements(sql)]


@pytest.mark.parametrize(
    "first",
    [
        "SELECT 'a;b'",
        "SELECT 'it''s; one'",
        "SELECT 'back\\'",
        "SELECT E'it\\'s; one'",
        "SELECT E'a'\n  'b\\';'",
        "SELECT E'a' -- note ' ;\n  'b\\';'",
        "SELECT U&'d\\0061t;a'",
        'SELECT 1 AS "a;b"',
        "SELECT $$ a; b $$",
        "SELECT $x$ a; $$ b; $y$ c; $x$",
        "SELECT a$b$c FROM t",
        "SELECT 1 /* a; /* b; */ c; */ + 1",
        "SELECT 1 -- a; b\n + 1",
        "CREATE RULE r AS ON DELETE TO t DO ALSO (SELECT 1; SELECT 2)",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql BEGIN ATOMIC SELECT 1; END",
        "CREATE OR REPLACE PROCEDURE p() LANGUAGE sql BEGIN ATOMIC "
        "SELECT CASE WHEN true THEN 1 END; SELECT 2; END",
        "CREATE FUNCTION f() RETURNS int LANGUAGE sql RETURN CASE WHEN true THEN 1 END",
        "CREATE FUNCTION f(begin int, atomic int) RETURNS int LANGUAGE sql RETURN 1",
        "DO $do$ BEGIN PERFORM 1; END $do$",
    ],
)
def test_statement_ends_only_at_its_own_semicolon(first):
    assert texts(f"{first};\nSELECT 'next'") == [first, "SELECT 'next'"]


@pytest.mark.parametrize("sql", ["", "  \n", "-- only; a comment", "/* a; */ ; ;\n-- b"])
def test_text_without_statements(sql):
    assert texts(sql) == []
    assert not has_statements(sql)


@pytest.mark.parametrize("sql", ["SELECT 'open; x", "SELECT 1 /* open; x", "SELECT $a$ x; $b$"])
def test_unterminated_text_stays_in_one_statement(sql):
    assert texts(sql) == [sql]


@pytest.mark.parametrize(
    "sql, expected",
    [
        ("commit", "COMMIT"),
        ("COMMIT AND CHAIN", "COMMIT"),
        ("/* x */ End", "END"),
        ("abort", "ABORT"),
        ("ROLLBACK", "ROLLBACK"),
        ("rollback work", "ROLLBACK"),
        ("ROLLBACK TO s", None),
        ("ROLLBACK WORK TO SAVEPOINT s", None),
        ("SAVEPOINT s", None),
        ("RELEASE s", None),
        ("START TRANSACTION", "START TRANSACTION"),
        ("PREPARE TRANSACTION 'x'", "PREPARE TRANSACTION"),
        ("PREPARE p AS SELECT 1", None),
        ("SET TRANSACTION ISOLATION LEVEL SERIALIZABLE", None),
        ("SELECT 'commit'", None),
    ],
)
def test_transaction_command(sql, expected):
    (statement,) = split_statements(sql)
    assert transaction_command(statement) == expected


@pytest.mark.parametrize(
    "sql",
    [
        "BEGIN; SELECT 1; COMMIT;",
        "begin work;\nSELECT 1;\nend transaction",
        "-- header\nSTART TRANSACTION; SELECT 1; COMMIT; -- footer",
    ],
)
def test_plain_outer_pair_is_removed(sql):
    assert texts(transactional_script(sql, "x")) == ["SELECT 1"]


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT 1; COMMIT;",
        "COMMIT; SELECT 1; BEGIN;",
        "BEGIN; SELECT 1;",
        "BEGIN; SELECT 1; COMMIT; SELECT 2;",
        "BEGIN; SELECT 1; COMMIT; BEGIN; SELECT 2; COMMIT;",
        "BEGIN ISOLATION LEVEL SERIALIZABLE; SELECT 1; COMMIT;",
        "BEGIN; SELECT 1; COMMIT AND CHAIN;",
        "BEGIN; SELECT 1; ROLLBACK;",
        "SELECT 1; /* ; */ rollback",
    ],
)
def test_other_transaction_commands_are_refused(sql):
    with pytest.raises(ValueError, match="transaction command"):
        transactional_script(sql, "x")


def test_script_without_transaction_commands_is_unchanged():
    sql = "-- a\nSELECT 1;\n\nDO $$ BEGIN COMMIT; END $$;\n"
    assert transactional_script(sql, "x") == sql
