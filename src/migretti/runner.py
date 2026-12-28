"""Execution of migration SQL together with its history record."""

from typing import Any, Callable, List, Sequence, Tuple

import psycopg
from psycopg.errors import ActiveSqlTransaction, UnsafeNewEnumValueUsage
from psycopg.pq import TransactionStatus

from migretti.files import Migration
from migretti.history import APPLIED, FAILED, ROLLING_BACK, RUNNING, History
from migretti.logging_setup import get_logger
from migretti.sql_split import (
    has_statements,
    refuse_nul,
    split_statements,
    transactional_script,
)

logger = get_logger()

UP = "up"
DOWN = "down"

_RESET_SESSION = "RESET SESSION AUTHORIZATION; RESET ROLE; RESET ALL"


def section_script(migration: Migration, direction: str) -> str:
    """Return the SQL of one section. Raises ValueError if it cannot run as declared."""
    script = migration.up if direction == UP else migration.down
    label = f"Migration {migration.path} ({direction})"
    if migration.no_transaction:
        refuse_nul(script, label)
        return script
    return transactional_script(script, label)


def _execute_in_transaction(conn: psycopg.Connection[Any], script: str) -> None:
    if has_statements(script):
        conn.execute(script)
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise RuntimeError(
            "The SQL ended the transaction it ran in, so part of it may be committed. "
            "Check the database before you continue."
        )
    conn.execute(_RESET_SESSION)


def _execute_statements(conn: psycopg.Connection[Any], script: str) -> None:
    for statement in split_statements(script):
        conn.execute(statement.text)
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError(
            "The SQL opened a transaction with BEGIN and did not commit it; PostgreSQL "
            "discards that part."
        )
    conn.execute(_RESET_SESSION)


def _run_marked(
    history: History, mig_id: str, script: str, finish: Callable[[], None]
) -> None:
    conn = history.conn
    try:
        _execute_statements(conn, script)
        with conn.transaction():
            finish()
    except BaseException:
        _mark_failed(history, mig_id)
        raise


def _mark_failed(history: History, mig_id: str) -> None:
    conn = history.conn
    try:
        if conn.info.transaction_status != TransactionStatus.IDLE:
            conn.rollback()
        conn.execute(_RESET_SESSION)
        history.set_status(mig_id, FAILED)
    except psycopg.Error as e:
        logger.warning(
            f"Could not set the status of {mig_id} to 'failed': {e}. The row keeps its "
            "present status, which also blocks the next run."
        )


def apply_one(history: History, migration: Migration, script: str) -> None:
    def finish() -> None:
        history.set_applied(migration.id)
        history.log(migration.id, migration.name, "UP", migration.checksum)

    if migration.no_transaction:
        history.insert(migration, RUNNING)
        _run_marked(history, migration.id, script, finish)
        return
    with history.conn.transaction():
        _execute_in_transaction(history.conn, script)
        history.insert(migration, APPLIED)
        history.log(migration.id, migration.name, "UP", migration.checksum)


def roll_back_one(history: History, migration: Migration, script: str) -> None:
    def finish() -> None:
        history.delete(migration.id)
        history.log(migration.id, migration.name, "DOWN", migration.checksum)

    if migration.no_transaction:
        history.set_status(migration.id, ROLLING_BACK)
        _run_marked(history, migration.id, script, finish)
        return
    with history.conn.transaction():
        _execute_in_transaction(history.conn, script)
        finish()


def run_seed(conn: psycopg.Connection[Any], script: str) -> None:
    with conn.transaction():
        _execute_in_transaction(conn, script)


def _check_deferred_constraints(conn: psycopg.Connection[Any]) -> None:
    conn.execute("SET CONSTRAINTS ALL IMMEDIATE")
    deferred = conn.execute(
        """
        SELECT string_agg(DISTINCT format('%I.%I', n.nspname, c.conname), ', ')
        FROM pg_catalog.pg_constraint c
        JOIN pg_catalog.pg_namespace n ON n.oid = c.connamespace
        WHERE c.condeferred AND NOT EXISTS (
            SELECT 1 FROM pg_catalog.pg_constraint o
            WHERE o.connamespace = c.connamespace AND o.conname = c.conname
              AND NOT o.condeferrable
        )
        """
    ).fetchone()
    if deferred and deferred[0]:
        conn.execute(f"SET CONSTRAINTS {deferred[0]} DEFERRED")


def dry_run(
    open_history: Callable[[], History],
    conn: psycopg.Connection[Any],
    plans: Sequence[Tuple[Migration, str]],
    direction: str,
) -> None:
    """Run all scripts and history changes in one transaction, then roll it back."""
    skipped: List[str] = []
    with conn.transaction(force_rollback=True):
        history = open_history()
        for migration, script in plans:
            logger.info(f"[DRY RUN] {direction} SQL of {migration.label}:\n{script}")
            if migration.no_transaction:
                logger.warning(
                    f"[DRY RUN] {migration.label} is non-transactional and was not "
                    "executed."
                )
                skipped.append(migration.id)
                continue
            try:
                _execute_in_transaction(conn, script)
                _check_deferred_constraints(conn)
                if direction == UP:
                    history.insert(migration, APPLIED)
                else:
                    history.delete(migration.id)
            except (UnsafeNewEnumValueUsage, ActiveSqlTransaction) as e:
                logger.warning(
                    f"[DRY RUN] {migration.label} cannot be checked in the same "
                    f"transaction as the migrations before it: {e}. This migration and "
                    "all later ones were not checked."
                )
                return
            except Exception as e:
                logger.error(f"[DRY RUN] {migration.label} failed: {e}")
                if skipped:
                    logger.error(
                        "[DRY RUN] The cause may be a migration that was not executed: "
                        f"{', '.join(skipped)}."
                    )
                raise
            logger.info(f"[DRY RUN] {migration.label} runs without errors.")
