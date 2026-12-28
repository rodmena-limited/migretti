"""Execution of migration SQL together with its history record."""

from typing import Any, Callable, List, NamedTuple, Sequence, Set, Tuple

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

_warned: Set[str] = set()


class _Session(NamedTuple):
    """Settings that a RESET would lose, because a SET command made them.

    A pooler in session mode applies the settings of a connection string with SET.
    """

    settings: List[Tuple[str, str]]
    user: str
    role: str

    @classmethod
    def read(cls, conn: psycopg.Connection[Any]) -> "_Session":
        """Read the state. Call it before the transaction of a migration starts."""
        settings: List[Tuple[str, str]] = []
        try:
            settings = conn.execute(
                """
                SELECT name, pg_catalog.current_setting(name)
                FROM pg_catalog.pg_settings
                WHERE source = 'session' AND context IN ('user', 'superuser')
                  AND name NOT IN ('transaction_deferrable', 'transaction_isolation',
                                   'transaction_read_only')
                ORDER BY name <> 'client_encoding', name
                """
            ).fetchall()
        except psycopg.Error as e:
            if conn.broken:
                raise
            _warn_once(
                f"Cannot read the settings of this session: {e}. Settings that a pooler "
                "makes with SET are lost after the first migration."
            )
        return cls(settings, *_user_and_role(conn))

    def restore(self, conn: psycopg.Connection[Any]) -> None:
        conn.execute(_RESET_SESSION)
        for name, value in self.settings:
            _restore_setting(conn, name, value)
        if _user_and_role(conn) != (self.user, self.role):
            _restore_setting(conn, "session_authorization", self.user)
            _restore_setting(conn, "role", self.role)


def _user_and_role(conn: psycopg.Connection[Any]) -> Tuple[str, str]:
    row = conn.execute(
        "SELECT session_user::text, pg_catalog.current_setting('role')"
    ).fetchone()
    return row if row else ("", "none")


def _restore_setting(conn: psycopg.Connection[Any], name: str, value: str) -> None:
    try:
        with conn.transaction():
            row = conn.execute("SELECT pg_catalog.current_setting(%s)", (name,)).fetchone()
            if row != (value,):
                conn.execute("SELECT pg_catalog.set_config(%s, %s, false)", (name, value))
    except psycopg.Error as e:
        if conn.broken:
            raise
        _warn_once(
            f"The setting {name} of this session was '{value}' before the migration and "
            f"cannot be restored: {e}"
        )


def _warn_once(message: str) -> None:
    if message not in _warned:
        logger.warning(message)
        _warned.add(message)


def section_script(migration: Migration, direction: str) -> str:
    """Return the SQL of one section. Raises ValueError if it cannot run as declared."""
    script = migration.up if direction == UP else migration.down
    label = f"Migration {migration.path} ({direction})"
    if migration.no_transaction:
        refuse_nul(script, label)
        return script
    return transactional_script(script, label)


def _execute_in_transaction(
    conn: psycopg.Connection[Any], script: str, session: _Session
) -> None:
    if has_statements(script):
        conn.execute(script)
    if conn.info.transaction_status != TransactionStatus.INTRANS:
        raise RuntimeError(
            "The SQL ended the transaction it ran in, so part of it may be committed. "
            "Check the database before you continue."
        )
    session.restore(conn)


def _execute_statements(
    conn: psycopg.Connection[Any], script: str, session: _Session
) -> None:
    for statement in split_statements(script):
        conn.execute(statement.text)
    if conn.info.transaction_status != TransactionStatus.IDLE:
        raise RuntimeError(
            "The SQL opened a transaction with BEGIN and did not commit it; PostgreSQL "
            "discards that part."
        )
    session.restore(conn)


def _run_marked(
    history: History, mig_id: str, script: str, finish: Callable[[], None]
) -> None:
    conn = history.conn
    session = _Session.read(conn)
    try:
        _execute_statements(conn, script, session)
        with conn.transaction():
            finish()
    except BaseException:
        _mark_failed(history, mig_id, session)
        raise


def _mark_failed(history: History, mig_id: str, session: _Session) -> None:
    conn = history.conn
    try:
        if conn.info.transaction_status != TransactionStatus.IDLE:
            conn.rollback()
        session.restore(conn)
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
    session = _Session.read(history.conn)
    with history.conn.transaction():
        _execute_in_transaction(history.conn, script, session)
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
    session = _Session.read(history.conn)
    with history.conn.transaction():
        _execute_in_transaction(history.conn, script, session)
        finish()


def run_seed(conn: psycopg.Connection[Any], script: str) -> None:
    session = _Session.read(conn)
    with conn.transaction():
        _execute_in_transaction(conn, script, session)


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
    session = _Session.read(conn)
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
                _execute_in_transaction(conn, script, session)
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
