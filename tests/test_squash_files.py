import os

import pytest

from migretti import squash
from migretti.files import load_migration


@pytest.fixture
def pending(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    os.makedirs("migrations")
    entries = []
    for mig_id in ("0001", "0002", "0003"):
        path = os.path.join("migrations", f"{mig_id}_m.sql")
        with open(path, "w", encoding="utf-8") as f:
            f.write(f"-- migrate: up\nSELECT {int(mig_id)};\n-- migrate: down\nSELECT 0;\n")
        entries.append(load_migration((mig_id, "m", path)))
    return entries


def contents():
    result = {}
    for name in sorted(os.listdir("migrations")):
        path = os.path.join("migrations", name)
        if os.path.isfile(path):
            with open(path, encoding="utf-8") as f:
                result[name] = f.read()
    return result


@pytest.mark.parametrize("failing", ["remove", "replace"])
def test_a_failed_squash_restores_the_files(pending, monkeypatch, failing):
    before = contents()
    original = getattr(os, failing)
    target = "0002_m.sql" if failing == "remove" else "0009_new.sql"

    def fail(path, *args):
        if os.path.basename(args[0] if args else path) == target:
            raise OSError("no space left")
        return original(path, *args)

    monkeypatch.setattr(squash.os, failing, fail)
    with pytest.raises(OSError, match="no space left"):
        squash._replace_files(pending, "migrations/0009_new.sql", "SELECT 1;")
    assert contents() == before


def test_a_squash_replaces_the_files(pending):
    squash._replace_files(pending, "migrations/0009_new.sql", "SELECT 1;")
    assert contents() == {"0009_new.sql": "SELECT 1;"}
