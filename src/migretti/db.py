"""Connections and the advisory lock."""

import re
import time
from contextlib import contextmanager
from typing import Any, Dict, Generator, Optional

import psycopg
from psycopg.conninfo import conninfo_to_dict
from psycopg.pq import TransactionStatus

from migretti.config import load_config
from migretti.history import ensure_schema, tracking_tables_exist
from migretti.logging_setup import get_logger

__all__ = [
    "DEFAULT_LOCK_ID",
    "advisory_lock",
    "ensure_schema",
    "get_connection",
    "get_lock_id",
    "tracking_tables_exist",
]

logger = get_logger()

DEFAULT_LOCK_ID = 894321
CONNECT_TIMEOUT_SECONDS = 10
LOCK_POLL_SECONDS = 0.25
LOCK_REMINDER_SECONDS = 60

_CONNINFO_HINT = (
    "the connection string cannot be used as it is. Percent-encode special characters "
    "such as @ : / ? # in the user name and password of a URL, and quote values with "
    "spaces in a key=value string."
)


def _log_notice(diagnostic: psycopg.errors.Diagnostic) -> None:
    severity = diagnostic.severity_nonlocalized or diagnostic.severity or "NOTICE"
    message = f"PostgreSQL {severity}: {diagnostic.message_primary}"
    if severity == "WARNING":
        logger.warning(message)
    else:
        logger.debug(message)


def _has_unescaped_password(conninfo: str) -> bool:
    _, scheme, rest = conninfo.partition("://")
    authority = re.split(r"[/?#]", rest, maxsplit=1)[0]
    return bool(scheme) and (
        rest.count("@") > 1 or ("@" in rest and "@" not in authority)
    )


def get_connection(env: Optional[str] = None) -> psycopg.Connection[Any]:
    """Open an autocommit connection. Raises RuntimeError if that is not possible."""
    db_config = load_config(env=env)["database"]
    if not db_config:
        raise RuntimeError(
            "No database configuration found. Set MG_DATABASE_URL or add a 'database' "
            "section to mg.yaml."
        )

    conninfo = str(db_config.get("conninfo", ""))
    if conninfo:
        try:
            params: Dict[str, Any] = dict(conninfo_to_dict(conninfo))
        except psycopg.Error:
            raise RuntimeError(f"Invalid database configuration: {_CONNINFO_HINT}") from None
    else:
        params = dict(db_config)

    params.setdefault("connect_timeout", CONNECT_TIMEOUT_SECONDS)
    params.setdefault("application_name", "migretti")
    params.pop("autocommit", None)

    try:
        conn = psycopg.connect(**params, autocommit=True, prepare_threshold=None)
    except (psycopg.Error, TypeError) as e:
        reason = _CONNINFO_HINT if _has_unescaped_password(conninfo) else e
        raise RuntimeError(f"Database connection failed: {reason}") from None
    conn.add_notice_handler(_log_notice)
    if conn.info.parameter_status("client_encoding") == "SQL_ASCII":
        conn.execute("SET client_encoding TO 'UTF8'")
    return conn


def get_lock_id(env: Optional[str] = None) -> int:
    lock_id: int = load_config(env=env).get("lock_id", DEFAULT_LOCK_ID)
    return lock_id


def _try_lock(conn: psycopg.Connection[Any], lock_id: int) -> bool:
    row = conn.execute("SELECT pg_try_advisory_lock(%s)", (lock_id,)).fetchone()
    return bool(row and row[0])


@contextmanager
def advisory_lock(
    conn: psycopg.Connection[Any], lock_id: int = DEFAULT_LOCK_ID
) -> Generator[None, None, None]:
    """Hold a session-level advisory lock on an autocommit connection.

    The wait polls pg_try_advisory_lock and has no open transaction between polls.
    """
    waited = 0.0
    while not _try_lock(conn, lock_id):
        if waited % LOCK_REMINDER_SECONDS == 0:
            logger.info(
                "Another migretti process holds the migration lock; waiting..."
            )
        time.sleep(LOCK_POLL_SECONDS)
        waited += LOCK_POLL_SECONDS
    try:
        yield
    finally:
        try:
            if conn.info.transaction_status != TransactionStatus.IDLE:
                conn.rollback()
            conn.execute("SELECT pg_advisory_unlock(%s)", (lock_id,))
        except psycopg.Error as e:
            logger.warning(
                f"Could not release advisory lock {lock_id}: {e}. PostgreSQL releases "
                "it when the connection closes."
            )
