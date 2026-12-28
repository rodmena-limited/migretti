import logging
import os
import stat

import pytest

from migretti.files import (
    get_migration_files,
    new_migration_id,
    one_line,
    parse_migration_sql,
    slugify,
)
from migretti.io_utils import atomic_write


@pytest.fixture
def project(tmp_path, monkeypatch):
    (tmp_path / "migrations").mkdir()
    monkeypatch.chdir(tmp_path)
    return tmp_path


@pytest.mark.parametrize(
    "up, down",
    [
        ("-- migrate: up", "-- migrate: down"),
        ("-- migrate:up", "-- migrate:down"),
        ("--migrate: UP", "--Migrate : Down"),
        ("\ufeff-- migrate: up", "  -- migrate: down (drops a)"),
        ("-- migrate up", "-- migrate down"),
    ],
)
def test_marker_spellings(up, down):
    parsed = parse_migration_sql(f"{up}\nSELECT 1;\n{down}\nSELECT 2;\n")
    assert parsed == ("SELECT 1;", "SELECT 2;", False)


@pytest.mark.parametrize(
    "content, message",
    [
        ("-- migrate: up\nSELECT 1;\n-- migrate: dwon\nSELECT 2;", "unknown marker"),
        ("-- migrate: up\nSELECT 1;\n-- migrate: upgrade x", "unknown marker"),
        ("-- migrate: up\nSELECT 1;\n-- migrate:\n", "unknown marker"),
        ("-- migrate: up\nSELECT 1;\n-- migrate: up\nSELECT 2;", "second"),
        ("SELECT 0;\n-- migrate: up\nSELECT 1;", "before the first section marker"),
    ],
)
def test_unclear_files_are_refused_or_reported(content, message, caplog):
    with pytest.raises(ValueError, match=message):
        parse_migration_sql(content)
    with caplog.at_level(logging.WARNING):
        parse_migration_sql(content, strict=False)
    assert message in caplog.text


@pytest.mark.parametrize(
    "content, expected",
    [
        (
            "-- migrate: up\n\n\n-- migrate: down\n\n\n"
            "-- migrate: up\n\nSELECT 1;\n\n-- migrate: down\n\nSELECT 2;\n",
            ("SELECT 1;", "SELECT 2;", False),
        ),
        (
            "-- migrate: up\n-- note\n-- migrate: up\nSELECT 1;\n-- migrate: down\nSELECT 2;",
            ("-- note\nSELECT 1;", "SELECT 2;", False),
        ),
        (
            "-- migrate: up\n-- migrate: down\nSELECT 2;\n-- migrate: up\nSELECT 1;",
            ("SELECT 1;", "SELECT 2;", False),
        ),
        (
            "-- migrate: no-transaction\n-- migrate: up\n-- migrate: up\nSELECT 1;",
            ("SELECT 1;", "", True),
        ),
    ],
)
def test_marker_may_repeat_after_an_empty_section(content, expected):
    assert parse_migration_sql(content) == expected


@pytest.mark.parametrize(
    "content",
    [
        "-- migrate: up\n-- migrate: up\nSELECT 1;\n-- migrate: up\nSELECT 2;",
        "-- migrate: up\nSELECT 1;\n-- migrate: down\n-- migrate: up\nSELECT 2;",
        "-- migrate: up\nSELECT 1;\n-- migrate: down\nSELECT 2;\n-- migrate: down\n",
    ],
)
def test_marker_may_not_repeat_after_sql(content):
    with pytest.raises(ValueError, match="first one is followed by SQL"):
        parse_migration_sql(content)


def test_ordinary_comments_are_not_markers():
    content = "-- migration: x\n-- migrate users later\n-- migrate: up\nSELECT 1;"
    assert parse_migration_sql(content)[0] == "SELECT 1;"


def test_unicode_line_separators_stay_in_the_text():
    value = "a\u2028b\u2029c\x0cd\x85e"
    up, _, _ = parse_migration_sql(f"-- migrate: up\r\nSELECT '{value}';\r\nSELECT 2;")
    assert up == f"SELECT '{value}';\nSELECT 2;"


def test_missing_directory(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    with pytest.raises(RuntimeError, match="No migrations/ directory"):
        get_migration_files()


def test_interrupted_squash_is_reported(project):
    (project / "migrations" / "01A_x.sql.tmp").write_text("x")
    with pytest.raises(RuntimeError, match="01A_x.sql.tmp"):
        get_migration_files()


def test_new_id_must_sort_last(project):
    (project / "migrations" / "0001_a.sql").write_text("x")
    assert new_migration_id() > "0001"
    (project / "migrations" / "20260101_b.sql").write_text("x")
    with pytest.raises(ValueError, match="20260101_b.sql"):
        new_migration_id()


def test_names():
    assert slugify("Add Users-Table!") == "add_users_table"
    assert one_line("a\n-- migrate: up\nb") == "a -- migrate: up b"
    for name in ("", "!!!", "добавить"):
        with pytest.raises(ValueError, match="no letter"):
            slugify(name)


def test_file_modes_and_cleanup(tmp_path):
    old = os.umask(0o027)
    try:
        for name, private, mode in (("a", False, 0o640), ("b", True, 0o600)):
            with atomic_write(str(tmp_path / name), private=private) as f:
                f.write("x")
            assert stat.S_IMODE((tmp_path / name).stat().st_mode) == mode
    finally:
        os.umask(old)
    with pytest.raises(KeyboardInterrupt), atomic_write(str(tmp_path / "c")):
        raise KeyboardInterrupt
    assert sorted(p.name for p in tmp_path.iterdir()) == ["a", "b"]


def test_exclusive_write_loses_no_file_created_meanwhile(tmp_path):
    target = tmp_path / "x"
    with pytest.raises(FileExistsError), atomic_write(str(target), exclusive=True) as f:
        f.write("new")
        target.write_text("other")
    assert target.read_text() == "other"
    assert [p.name for p in tmp_path.iterdir()] == ["x"]
