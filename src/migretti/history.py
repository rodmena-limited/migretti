"""The history tables _migrations and _migrations_log."""

import getpass
import os
import re
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

import psycopg
from psycopg import sql

from migretti.files import Migration, calculate_checksum, get_migration_files, read_file
from migretti.logging_setup import get_logger

logger = get_logger()

TABLE = "_migrations"
LOG_TABLE = "_migrations_log"

APPLIED = "applied"
RUNNING = "running"
ROLLING_BACK = "rolling_back"
FAILED = "failed"

_PATH_ELEMENT = re.compile(r'("(?:[^"]|"")*")|([^,\s"]+)')
_REQUIRED_COLUMNS = {"id", "name", "applied_at", "checksum"}


class Record(NamedTuple):
    id: str
    name: str
    checksum: Optional[str]
    status: str


def _performed_by() -> str:
    for source in (os.getlogin, getpass.getuser):
        try:
            return source()[:255]
        except (OSError, KeyError, ImportError):
            continue
    return "system"


def _local_checksums() -> Tuple[List[str], List[str]]:
    ids, checksums = [], []
    for mig_id, _, path in get_migration_files():
        try:
            checksum = calculate_checksum(read_file(path))
        except (OSError, RuntimeError, ValueError):
            continue
        ids.append(mig_id)
        checksums.append(checksum)
    return ids, checksums


def _schemas_with_history(conn: psycopg.Connection[Any]) -> List[str]:
    rows = conn.execute(
        """
        SELECT s.name
        FROM unnest(current_schemas(false)) WITH ORDINALITY AS s (name, position)
        JOIN pg_catalog.pg_namespace n ON n.nspname = s.name
        JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid
        WHERE c.relname = %s AND c.relkind IN ('r', 'p', 'v', 'f')
        ORDER BY s.position
        """,
        (TABLE,),
    ).fetchall()
    return [row[0] for row in rows]


def _first_schema(conn: psycopg.Connection[Any]) -> Tuple[Optional[str], bool]:
    row = conn.execute(
        """
        SELECT current_schema(),
               current_schema() = current_user
               AND position('$user' IN current_setting('search_path')) > 0
        """
    ).fetchone()
    return (row[0], bool(row[1])) if row else (None, False)


class History:
    def __init__(self, conn: psycopg.Connection[Any], schema: str) -> None:
        self.conn = conn
        self.schema = schema
        self.table = sql.Identifier(schema, TABLE)
        self.log_table = sql.Identifier(schema, LOG_TABLE)

    @classmethod
    def find(
        cls, conn: psycopg.Connection[Any], schema: Optional[str] = None
    ) -> Optional["History"]:
        """Locate the history without changing the database."""
        if schema is not None:
            history = cls(conn, schema)
            if history._columns(TABLE):
                return history
            expected = history._schema_exists() or history._in_search_path()
            other = None if expected else history._other_history()
            if other:
                raise RuntimeError(
                    f"history_schema in mg.yaml names the schema '{schema}', which does "
                    f"not exist, but the history in schema '{other}' contains migrations "
                    f"of this project. For a new tenant or service with a history of its "
                    f"own, create the schema '{schema}' first. If the name is mistyped, "
                    f"set history_schema to '{other}'."
                )
            return None

        first, is_user_schema = _first_schema(conn)
        for name in _schemas_with_history(conn):
            history = cls(conn, name)
            if name == first:
                return history
            overlap = history._overlap_with_files()
            if not overlap:
                continue
            if is_user_schema and overlap == "content":
                return history
            raise RuntimeError(
                f"Schema '{first}' comes first in the search_path and has no migration "
                f"history, but the history in schema '{name}' lists migrations of this "
                f"project. Set history_schema in mg.yaml to '{name}' to continue "
                f"that history, or to '{first}' to start a separate one."
            )
        return None

    @classmethod
    def open(
        cls, conn: psycopg.Connection[Any], schema: Optional[str] = None
    ) -> "History":
        """Locate the history, and create or upgrade its tables if needed."""
        history = cls.find(conn, schema)
        if history is None:
            target = schema or _first_schema(conn)[0]
            if target is None:
                raise RuntimeError(
                    "None of the schemas in the search_path exists, so the migration "
                    "history cannot be created. Create the schema, or set "
                    "history_schema in mg.yaml."
                )
            history = cls(conn, target)
            other = history._other_history()
            if other:
                logger.warning(
                    f"A new migration history starts in schema '{target}', although the "
                    f"history in schema '{other}' contains migrations of this project. If "
                    "they belong together, set history_schema in mg.yaml to "
                    f"'{other}'."
                )
        history.ensure_tables()
        return history

    def _other_history(self) -> Optional[str]:
        """Return another schema whose history has a checksum of a local file.

        Histories that cannot be read at once are left out.
        """
        rows = self.conn.execute(
            """
            SELECT n.nspname
            FROM pg_catalog.pg_class c
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE c.relname = %s AND c.relkind IN ('r', 'p')
              AND n.nspname <> %s AND n.nspname !~ '^pg_'
              AND has_schema_privilege(n.oid, 'USAGE')
              AND has_table_privilege(c.oid, 'SELECT')
            ORDER BY n.nspname
            """,
            (TABLE, self.schema),
        ).fetchall()
        if not rows:
            return None
        ids, checksums = _local_checksums()
        for (name,) in rows:
            table = sql.Identifier(name, TABLE)
            try:
                with self.conn.transaction(force_rollback=True):
                    self.conn.execute(
                        sql.SQL("LOCK TABLE {} IN ACCESS SHARE MODE NOWAIT").format(table)
                    )
                    match = self.conn.execute(
                        sql.SQL(
                            "SELECT 1 FROM {} WHERE (id::text, checksum::text) IN "
                            "(SELECT * FROM unnest(%s::text[], %s::text[])) LIMIT 1"
                        ).format(table),
                        (ids, checksums),
                    ).fetchone()
            except psycopg.Error:
                continue
            if match:
                return str(name)
        return None

    def _columns(self, table: str) -> List[str]:
        rows = self.conn.execute(
            """
            SELECT a.attname
            FROM pg_catalog.pg_attribute a
            JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
            JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = %s AND c.relname = %s AND c.relkind IN ('r', 'p', 'v', 'f')
              AND a.attnum > 0 AND NOT a.attisdropped
            """,
            (self.schema, table),
        ).fetchall()
        return [row[0] for row in rows]

    def _overlap_with_files(self) -> str:
        """Return "content", "name" or "" for the best match with a local file."""
        if not _REQUIRED_COLUMNS <= set(self._columns(TABLE)):
            return ""
        query = sql.SQL("SELECT id, name, checksum FROM {}").format(self.table)
        rows = {row[0]: row[1:] for row in self.conn.execute(query)}
        overlap = ""
        for mig_id, name, path in get_migration_files():
            stored_name, stored_checksum = rows.get(mig_id, (None, None))
            if stored_checksum and stored_checksum == calculate_checksum(read_file(path)):
                return "content"
            if stored_name == name:
                overlap = "name"
        return overlap

    def _status_expression(self) -> sql.Composable:
        if "status" in self._columns(TABLE):
            return sql.Identifier("status")
        return sql.SQL("'applied'::text")

    def ensure_tables(self) -> None:
        """Create missing tables and columns of this history."""
        columns = set(self._columns(TABLE))
        if columns and not _REQUIRED_COLUMNS <= columns:
            raise RuntimeError(
                f"Table {self.schema}.{TABLE} exists, but migretti did not create it: "
                f"columns {', '.join(sorted(_REQUIRED_COLUMNS - columns))} are missing. "
                "Set history_schema in mg.yaml to another schema."
            )
        with self.conn.transaction():
            if not columns:
                self._create_schema()
                self.conn.execute(
                    sql.SQL(
                        """
                        CREATE TABLE {} (
                            id VARCHAR(26) PRIMARY KEY,
                            name VARCHAR(255) NOT NULL,
                            applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            checksum VARCHAR(64),
                            status VARCHAR(20) DEFAULT 'applied'
                        )
                        """
                    ).format(self.table)
                )
            elif "status" not in columns:
                self.conn.execute(
                    sql.SQL(
                        "ALTER TABLE {} ADD COLUMN status VARCHAR(20) DEFAULT 'applied'"
                    ).format(self.table)
                )
            if not self._columns(LOG_TABLE):
                self.conn.execute(
                    sql.SQL(
                        """
                        CREATE TABLE {} (
                            id BIGSERIAL PRIMARY KEY,
                            migration_id VARCHAR(26) NOT NULL,
                            name VARCHAR(255) NOT NULL,
                            action VARCHAR(10) NOT NULL,
                            performed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                            performed_by VARCHAR(255),
                            checksum VARCHAR(64)
                        )
                        """
                    ).format(self.log_table)
                )

    def _schema_exists(self) -> bool:
        row = self.conn.execute(
            "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = %s", (self.schema,)
        ).fetchone()
        return row is not None

    def _in_search_path(self) -> bool:
        """True if the search_path of the connection names this schema."""
        row = self.conn.execute(
            "SELECT current_setting('search_path'), current_user::text"
        ).fetchone()
        path, user = row if row else ("", "")
        for quoted, plain in _PATH_ELEMENT.findall(path):
            name = quoted[1:-1].replace('""', '"') if quoted else plain.lower()
            if (user if name == "$user" else name) == self.schema:
                return True
        return False

    def _create_schema(self) -> None:
        if not self._schema_exists():
            self.conn.execute(
                sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(self.schema))
            )

    def records(self) -> List[Record]:
        """Return all rows, the latest applied first."""
        query = sql.SQL(
            "SELECT id, name, checksum, {} FROM {} ORDER BY applied_at DESC, id DESC"
        ).format(self._status_expression(), self.table)
        return [Record(*row) for row in self.conn.execute(query)]

    def head(self) -> Optional[Dict[str, Any]]:
        query = sql.SQL(
            "SELECT id, name, applied_at FROM {} WHERE {} = 'applied' "
            "ORDER BY applied_at DESC, id DESC LIMIT 1"
        ).format(self.table, self._status_expression())
        row = self.conn.execute(query).fetchone()
        return {"id": row[0], "name": row[1], "applied_at": row[2]} if row else None

    def insert(self, migration: Migration, status: str) -> None:
        self.conn.execute(
            sql.SQL(
                "INSERT INTO {} (id, name, checksum, status) VALUES (%s, %s, %s, %s)"
            ).format(self.table),
            (migration.id, migration.name, migration.checksum, status),
        )

    def set_status(self, mig_id: str, status: str) -> None:
        self.conn.execute(
            sql.SQL("UPDATE {} SET status = %s WHERE id = %s").format(self.table),
            (status, mig_id),
        )

    def set_applied(self, mig_id: str) -> None:
        self.conn.execute(
            sql.SQL(
                "UPDATE {} SET status = 'applied', applied_at = NOW() WHERE id = %s"
            ).format(self.table),
            (mig_id,),
        )

    def set_checksum(self, mig_id: str, checksum: str) -> None:
        self.conn.execute(
            sql.SQL("UPDATE {} SET checksum = %s WHERE id = %s").format(self.table),
            (checksum, mig_id),
        )

    def delete(self, mig_id: str) -> None:
        self.conn.execute(
            sql.SQL("DELETE FROM {} WHERE id = %s").format(self.table), (mig_id,)
        )

    def log(self, mig_id: str, name: str, action: str, checksum: Optional[str]) -> None:
        self.conn.execute(
            sql.SQL(
                "INSERT INTO {} (migration_id, name, action, performed_by, checksum) "
                "VALUES (%s, %s, %s, %s, %s)"
            ).format(self.log_table),
            (mig_id, name, action, _performed_by(), checksum),
        )


def tracking_tables_exist(conn: psycopg.Connection[Any]) -> bool:
    """True if a _migrations table is visible through the search_path."""
    row = conn.execute("SELECT to_regclass(%s) IS NOT NULL", (TABLE,)).fetchone()
    return bool(row and row[0])


def ensure_schema(conn: psycopg.Connection[Any]) -> None:
    """Create or upgrade the history tables found through the search_path."""
    History.open(conn)


def get_applied_migrations(conn: psycopg.Connection[Any]) -> Set[str]:
    return {mig_id for mig_id, _, _ in get_applied_migrations_details(conn)}


def get_applied_migrations_details(
    conn: psycopg.Connection[Any],
) -> List[Tuple[str, str, str]]:
    """Return id, name and checksum of the applied migrations, the latest first."""
    return conn.execute(
        "SELECT id, name, checksum FROM _migrations WHERE status = 'applied' "
        "ORDER BY applied_at DESC, id DESC"
    ).fetchall()


def check_failed_migrations(conn: psycopg.Connection[Any]) -> List[Tuple[str, str]]:
    """Return id and name of the migrations that did not finish."""
    return conn.execute(
        "SELECT id, name FROM _migrations WHERE status <> 'applied' ORDER BY id"
    ).fetchall()
