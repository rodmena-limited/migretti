import importlib
import inspect

import pytest

INTERFACE = {
    "migretti.core": {
        "apply_migrations": ["limit", "env", "dry_run", "allow_out_of_order"],
        "rollback_migrations": ["steps", "env", "dry_run", "allow_missing_down"],
        "get_migration_status": ["env", "include_missing"],
        "get_head": ["env"],
        "verify_checksums": ["env"],
        "fix_migration": ["mig_id", "mark_applied", "env"],
        "parse_migration_sql": ["content", "filepath", "strict"],
        "calculate_checksum": ["content"],
        "ensure_schema": ["conn"],
        "tracking_tables_exist": ["conn"],
        "get_applied_migrations": ["conn"],
        "get_applied_migrations_details": ["conn"],
        "check_failed_migrations": ["conn"],
        "get_migration_files": [],
    },
    "migretti.db": {
        "get_connection": ["env"],
        "get_lock_id": ["env"],
        "advisory_lock": ["conn", "lock_id"],
        "ensure_schema": ["conn"],
        "tracking_tables_exist": ["conn"],
    },
    "migretti.files": {
        "get_migration_files": [],
        "load_migration": ["entry", "strict"],
    },
    "migretti.runner": {"section_script": ["migration", "direction"]},
    "migretti.sql_split": {
        "has_statements": ["sql"],
        "split_statements": ["sql"],
    },
    "migretti.hooks": {"execute_hook": ["hook_name", "env"]},
    "migretti.__main__": {"main": []},
}


@pytest.mark.parametrize(
    "module,name,parameters",
    [(m, n, p) for m, names in INTERFACE.items() for n, p in names.items()],
)
def test_names_that_other_programs_import_stay(module, name, parameters):
    function = getattr(importlib.import_module(module), name)
    assert list(inspect.signature(function).parameters) == parameters


def test_the_direction_constants_stay():
    runner = importlib.import_module("migretti.runner")
    assert (runner.UP, runner.DOWN) == ("up", "down")


def test_a_file_can_be_checked_without_a_database(tmp_path, monkeypatch):
    from migretti.files import get_migration_files, load_migration
    from migretti.runner import DOWN, UP, section_script

    (tmp_path / "migrations").mkdir()
    good = tmp_path / "migrations" / "0001_good.sql"
    good.write_text(
        "-- migrate: up\nSELECT 1;\n-- migrate: down\nSELECT 2;\n", encoding="utf-8"
    )
    bad = tmp_path / "migrations" / "0002_bad.sql"
    bad.write_text("-- migrate: up\nSELECT 1;\nCOMMIT;\nSELECT 2;\n", encoding="utf-8")
    monkeypatch.chdir(tmp_path)
    first, second = get_migration_files()
    migration = load_migration(first)
    assert section_script(migration, UP) == "SELECT 1;"
    assert section_script(migration, DOWN) == "SELECT 2;"
    with pytest.raises(ValueError, match="COMMIT"):
        section_script(load_migration(second), UP)
