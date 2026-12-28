import argparse
import os
import shutil
import sys
from typing import List, Tuple

from migretti.config import load_config
from migretti.core import locked_connection, refuse_dirty
from migretti.files import (
    MIGRATIONS_DIR,
    Migration,
    get_migration_files,
    load_migration,
    new_migration_id,
    one_line,
    slugify,
)
from migretti.history import History
from migretti.io_utils import atomic_write
from migretti.logging_setup import get_logger
from migretti.runner import DOWN, UP, section_script
from migretti.sql_split import has_statements

logger = get_logger()

BACKUP_DIR = f"{MIGRATIONS_DIR}/.squash_backup"


def _refuse_unsuitable(pending: List[Migration], allow_missing_down: bool) -> None:
    separate = [m.label for m in pending if m.no_transaction]
    if separate:
        raise RuntimeError(
            "Non-transactional migrations cannot be squashed, because their statements "
            f"must run outside a transaction: {', '.join(separate)}. Apply them first."
        )
    without_down = [m.label for m in pending if not has_statements(m.down)]
    if without_down and not allow_missing_down:
        raise RuntimeError(
            f"No down SQL in {', '.join(without_down)}. A rollback of the squashed "
            "migration would leave their changes in place. Add the down SQL, or pass "
            "--allow-missing-down."
        )


def _section(pending: List[Migration], direction: str) -> str:
    ordered = pending if direction == UP else list(reversed(pending))
    parts = []
    for migration in ordered:
        script = section_script(migration, direction).strip()
        if script and not script.endswith(";"):
            script += "\n;"
        parts.append(f"-- Source: {os.path.basename(migration.path)}\n{script}")
    return "\n\n".join(parts)


def _replace_files(pending: List[Migration], new_path: str, content: str) -> None:
    os.makedirs(BACKUP_DIR, exist_ok=True)
    backups: List[Tuple[str, str]] = []
    for migration in pending:
        backup = os.path.join(BACKUP_DIR, os.path.basename(migration.path))
        shutil.copy2(migration.path, backup)
        backups.append((migration.path, backup))
        logger.info(f"Backed up {migration.path} -> {backup}")

    temporary = new_path + ".tmp"
    try:
        with atomic_write(temporary, exclusive=True) as f:
            f.write(content)
        for path, _ in backups:
            os.remove(path)
            logger.info(f"Deleted {path}")
        os.replace(temporary, new_path)
    except BaseException:
        for path, backup in backups:
            if not os.path.exists(path):
                shutil.copy2(backup, path)
        if os.path.exists(temporary):
            os.remove(temporary)
        logger.error("Squash failed; the original files were restored.")
        raise


def cmd_squash(args: argparse.Namespace) -> None:
    """Combine all pending migrations into one new migration file."""
    dry_run = getattr(args, "dry_run", False)
    env = getattr(args, "env", None)
    name = one_line(args.name)
    slug = slugify(name)

    with locked_connection(env) as conn:
        history = History.find(conn, load_config(env=env).get("history_schema"))
        records = history.records() if history else []
        refuse_dirty(records)
        applied = {r.id for r in records}
        entries = [m for m in get_migration_files() if m[0] not in applied]
        if len(entries) < 2:
            logger.info(f"{len(entries)} pending migration(s). Nothing to squash.")
            return

        pending = [load_migration(entry) for entry in entries]
        _refuse_unsuitable(pending, getattr(args, "allow_missing_down", False))

        prefix = "[DRY RUN] " if dry_run else ""
        logger.info(f"{prefix}Squashing {len(pending)} migrations:")
        for migration in pending:
            logger.info(f"  - {migration.name}")

        new_id = new_migration_id()
        new_path = os.path.join(MIGRATIONS_DIR, f"{new_id}_{slug}.sql")
        content = (
            f"-- migration: {name} (Squashed)\n-- id: {new_id}\n\n"
            f"-- migrate: up\n{_section(pending, UP)}\n\n"
            f"-- migrate: down\n{_section(pending, DOWN)}\n"
        )

        if dry_run:
            logger.info(f"{prefix}Would create {new_path}:\n{content}")
            for migration in pending:
                logger.info(f"{prefix}Would back up and delete {migration.path}")
            return

        try:
            _replace_files(pending, new_path, content)
        except OSError as e:
            logger.error(f"Failed to squash migrations: {e}")
            sys.exit(1)
        print(f"Created squashed migration: {new_path}")
        print(f"Backups saved to: {BACKUP_DIR}/")
        print("You can delete backups after verifying the squashed migration works.")
        print(
            "Other databases that already applied the original files will see the new "
            "file as pending. Squash only migrations that no other database has applied."
        )
