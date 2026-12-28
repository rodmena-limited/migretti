"""The operations behind the mg commands."""

from contextlib import contextmanager
from typing import Any, Dict, Generator, List, Optional, Sequence, Tuple

import psycopg

from migretti.config import load_config, load_hooks
from migretti.db import advisory_lock, get_connection, get_lock_id
from migretti.files import (
    Migration,
    calculate_checksum,
    get_migration_files,
    load_migration,
    parse_migration_sql,
    read_file,
    require_migrations_dir,
)
from migretti.history import (
    APPLIED,
    History,
    Record,
    check_failed_migrations,
    ensure_schema,
    get_applied_migrations,
    get_applied_migrations_details,
    tracking_tables_exist,
)
from migretti.hooks import run_hook
from migretti.logging_setup import get_logger
from migretti.runner import DOWN, UP, apply_one, roll_back_one, section_script
from migretti.runner import dry_run as run_dry
from migretti.sql_split import has_statements

__all__ = [
    "apply_migrations",
    "calculate_checksum",
    "check_failed_migrations",
    "ensure_schema",
    "fix_migration",
    "get_applied_migrations",
    "get_applied_migrations_details",
    "get_head",
    "get_migration_files",
    "get_migration_status",
    "locked_connection",
    "parse_migration_sql",
    "refuse_dirty",
    "rollback_migrations",
    "tracking_tables_exist",
    "verify_checksums",
]

logger = get_logger()


def _history_schema(env: Optional[str]) -> Optional[str]:
    schema: Optional[str] = load_config(env=env).get("history_schema")
    return schema


@contextmanager
def locked_connection(
    env: Optional[str],
) -> Generator[psycopg.Connection[Any], None, None]:
    """Open a connection and hold the advisory lock of the profile."""
    lock_id = get_lock_id(env=env)
    conn = get_connection(env=env)
    try:
        with advisory_lock(conn, lock_id=lock_id):
            yield conn
    finally:
        conn.close()


@contextmanager
def _reading_history(env: Optional[str]) -> Generator[Optional[History], None, None]:
    conn = get_connection(env=env)
    try:
        yield History.find(conn, _history_schema(env))
    finally:
        conn.close()


def _existing_history(
    conn: psycopg.Connection[Any], env: Optional[str], dry_run: bool = False
) -> Optional[History]:
    history = History.find(conn, _history_schema(env))
    if history is not None and not dry_run:
        history.ensure_tables()
    return history


def refuse_dirty(records: Sequence[Record]) -> None:
    dirty = [r for r in records if r.status != APPLIED]
    if not dirty:
        return
    logger.error("❌ Database is in a DIRTY STATE. These migrations did not finish:")
    for record in dirty:
        logger.error(f"  - {record.id} ({record.name}), status {record.status}")
    logger.error(
        "Bring the database into a known state by hand. Then run "
        "'mg fix <id> --applied' if the migration is now completely in place, or "
        "'mg fix <id> --remove' if it is completely undone."
    )
    raise RuntimeError("Dirty database state.")


def _refuse_out_of_order(
    pending: Sequence[Tuple[str, str, str]], applied: Dict[str, Record]
) -> None:
    if not applied:
        return
    newest = max(applied)
    out_of_order = [entry for entry in pending if entry[0] < newest]
    if not out_of_order:
        return
    for mig_id, name, _ in out_of_order:
        logger.error(
            f"Out-of-order migration: {mig_id} ({name}) sorts before "
            f"already-applied {newest}."
        )
    raise RuntimeError(
        "Out-of-order migrations detected (this usually happens after merging a "
        "branch). Review them, then re-run with --allow-out-of-order to apply anyway."
    )


def apply_migrations(
    limit: Optional[int] = None,
    env: Optional[str] = None,
    dry_run: bool = False,
    allow_out_of_order: bool = False,
) -> None:
    require_migrations_dir()
    hooks = load_hooks(env=env)
    if dry_run:
        logger.info("[DRY RUN] Hooks are not executed.")
    else:
        run_hook("pre_apply", hooks)

    with locked_connection(env) as conn:
        history = (
            _existing_history(conn, env, dry_run=True)
            if dry_run
            else History.open(conn, _history_schema(env))
        )
        records = history.records() if history else []
        refuse_dirty(records)
        applied = {r.id: r for r in records}
        pending = [m for m in get_migration_files() if m[0] not in applied]
        if not pending:
            logger.info("No pending migrations.")
            return
        if not allow_out_of_order:
            _refuse_out_of_order(pending, applied)

        selected = pending if limit is None else pending[:limit]
        logger.info(
            f"Found {len(pending)} pending migration(s); applying {len(selected)}."
        )
        plans = []
        for entry in selected:
            migration = load_migration(entry)
            plans.append((migration, section_script(migration, UP)))

        if dry_run or history is None:
            run_dry(lambda: History.open(conn, _history_schema(env)), conn, plans, UP)
            return
        for migration, script in plans:
            logger.info(f"Applying {migration.id} - {migration.name}...")
            try:
                apply_one(history, migration, script)
            except Exception as e:
                logger.error(f"Failed to apply {migration.id}: {e}")
                raise
            logger.info(f"Applied {migration.id}.")
    run_hook("post_apply", hooks)


def _rollback_plan(
    record: Record, paths: Dict[str, str], allow_missing_down: bool
) -> Tuple[Migration, str]:
    path = paths.get(record.id)
    if path is None:
        raise RuntimeError(
            f"File for migration {record.id} ({record.name}) not found; cannot roll back."
        )
    migration = load_migration((record.id, record.name, path), strict=False)
    if migration.checksum != record.checksum:
        logger.warning(f"{path} has changed since it was applied; its present down SQL runs.")
    if not has_statements(migration.down) and not allow_missing_down:
        raise RuntimeError(
            f"Migration {migration.label} has no '-- migrate: down' SQL. Rolling it back "
            "would delete its history while leaving its schema changes in place. Pass "
            "--allow-missing-down to do this anyway."
        )
    return migration, section_script(migration, DOWN)


def rollback_migrations(
    steps: int = 1,
    env: Optional[str] = None,
    dry_run: bool = False,
    allow_missing_down: bool = False,
) -> None:
    if steps < 1:
        raise ValueError(f"steps must be a positive integer, got {steps}.")
    require_migrations_dir()
    hooks = load_hooks(env=env)
    if dry_run:
        logger.info("[DRY RUN] Hooks are not executed.")
    else:
        run_hook("pre_rollback", hooks)

    with locked_connection(env) as conn:
        history = _existing_history(conn, env, dry_run)
        records = history.records() if history else []
        refuse_dirty(records)
        if history is None or not records:
            logger.info("No migrations to rollback.")
            return

        paths = {mig_id: path for mig_id, _, path in get_migration_files()}
        plans = [
            _rollback_plan(record, paths, allow_missing_down)
            for record in records[:steps]
        ]
        logger.info(f"Rolling back {len(plans)} migration(s):")
        for migration, _ in plans:
            logger.info(f"  - {migration.label}")

        if dry_run:
            run_dry(lambda: History.open(conn, _history_schema(env)), conn, plans, DOWN)
            return
        for migration, script in plans:
            logger.info(f"Rolling back {migration.id} - {migration.name}...")
            try:
                roll_back_one(history, migration, script)
            except Exception as e:
                logger.error(f"Failed to rollback {migration.id}: {e}")
                raise
            logger.info(f"Rolled back {migration.id}.")
    run_hook("post_rollback", hooks)


def fix_migration(mig_id: str, mark_applied: bool, env: Optional[str] = None) -> None:
    """Set the recorded state of one migration without running its SQL."""
    with locked_connection(env) as conn:
        history = _existing_history(conn, env)
        records = history.records() if history else []
        record = next((r for r in records if r.id == mig_id), None)
        if history is None or record is None:
            raise RuntimeError(
                f"No record of migration '{mig_id}' in the history; nothing to fix."
            )
        if record.status == APPLIED:
            effect = (
                "Only its checksum is updated."
                if mark_applied
                else "The next 'mg apply' runs its SQL again."
            )
            logger.warning(
                f"Migration {mig_id} ({record.name}) was not dirty. {effect}"
            )

        checksum = record.checksum
        if mark_applied:
            paths = {i: path for i, _, path in get_migration_files()}
            if mig_id in paths:
                checksum = calculate_checksum(read_file(paths[mig_id]))

        with conn.transaction():
            if mark_applied:
                if checksum is not None:
                    history.set_checksum(mig_id, checksum)
                if record.status != APPLIED:
                    history.set_applied(mig_id)
                result = "marked as applied"
            else:
                history.delete(mig_id)
                result = "removed from the history; it is pending again"
            history.log(mig_id, record.name, "FIX", checksum)
        logger.info(
            f"Migration {mig_id} ({record.name}) {result}. Previous status: {record.status}."
        )


def verify_checksums(env: Optional[str] = None) -> bool:
    """Compare every applied migration with its file; changed and missing files fail."""
    require_migrations_dir()
    with _reading_history(env) as history:
        if history is None:
            logger.warning(
                "No migration history found, so nothing was compared. Either no "
                "migration is applied yet, or the history is in another schema."
            )
            return True
        records = history.records()

    applied = [r for r in records if r.status == APPLIED]
    for record in records:
        if record.status != APPLIED:
            logger.warning(
                f"Migration {record.id} ({record.name}) did not finish "
                f"(status {record.status}) and is not verified."
            )

    paths = {mig_id: path for mig_id, _, path in get_migration_files()}
    issues = []
    for record in applied:
        path = paths.get(record.id)
        if path is None:
            issues.append(
                f"Applied migration {record.id} ({record.name}) has no file on disk."
            )
        elif calculate_checksum(read_file(path)) != record.checksum:
            issues.append(f"Checksum mismatch for {record.id} ({record.name})")

    for issue in issues:
        logger.error(issue)
    if not issues:
        logger.info("All applied migrations match files on disk.")
    return not issues


def get_migration_status(
    env: Optional[str] = None, include_missing: bool = False
) -> List[Dict[str, str]]:
    """Return id, name and status of every migration file, sorted by id.

    include_missing: also return the history rows that have no file. These have the
    key "file" with the value "missing".
    """
    files = get_migration_files()
    with _reading_history(env) as history:
        records = {r.id: r for r in history.records()} if history else {}

    result = []
    for mig_id, name, _ in files:
        record = records.pop(mig_id, None)
        status = record.status if record else "pending"
        result.append({"id": mig_id, "name": name, "status": status})
    for record in records.values() if include_missing else ():
        result.append(
            {
                "id": record.id,
                "name": record.name,
                "status": record.status,
                "file": "missing",
            }
        )
    return sorted(result, key=lambda item: item["id"])


def get_head(env: Optional[str] = None) -> Optional[Dict[str, Any]]:
    """Return the latest applied migration."""
    with _reading_history(env) as history:
        return history.head() if history else None
