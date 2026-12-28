"""Migration files: names, ids, checksums and the section format."""

import glob
import hashlib
import os
import re
from dataclasses import dataclass
from typing import Dict, List, Tuple

from migretti.logging_setup import get_logger
from migretti.sql_split import has_statements
from migretti.ulid import ULID

logger = get_logger()

MIGRATIONS_DIR = "migrations"
MIGRATION_ID_RE = re.compile(r"^[A-Za-z0-9]{1,26}$")

_MARKER = re.compile(r"^\s*--\s*migrate\s*:\s*(\S*)", re.IGNORECASE)
_MARKER_WITHOUT_COLON = re.compile(
    r"^\s*--\s*migrate\s+(up|down|no-transaction)\s*$", re.IGNORECASE
)
_NEWLINE = re.compile(r"\r\n|\r|\n")


@dataclass(frozen=True)
class Migration:
    id: str
    name: str
    path: str
    up: str
    down: str
    no_transaction: bool
    checksum: str

    @property
    def label(self) -> str:
        return f"{self.id} ({self.name})"


def _marker(line: str) -> str:
    found = _MARKER.match(line) or _MARKER_WITHOUT_COLON.match(line)
    if found is None:
        return ""
    return found.group(1).lower().rstrip(":;,.") or "(empty)"


def parse_migration_sql(
    content: str, filepath: str = "<unknown>", strict: bool = True
) -> Tuple[str, str, bool]:
    """Return (up SQL, down SQL, no_transaction).

    With strict=False, problems that strict mode raises as ValueError are logged
    as warnings, except a missing or empty up section.
    """

    def problem(text: str) -> None:
        if strict:
            raise ValueError(f"Migration {filepath} {text}")
        logger.warning(f"Migration {filepath} {text}")

    sections: Dict[str, List[str]] = {"": [], "up": [], "down": []}
    seen = set()
    current = ""
    no_transaction = False

    for number, line in enumerate(_NEWLINE.split(content.lstrip("\ufeff")), start=1):
        word = _marker(line)
        if word in ("up", "down"):
            if word in seen and has_statements("\n".join(sections[word])):
                problem(
                    f"has a second '-- migrate: {word}' marker in line {number}, and the "
                    "first one is followed by SQL"
                )
            seen.add(word)
            current = word
            continue
        if word == "no-transaction":
            no_transaction = True
            continue
        if word:
            problem(
                f"has an unknown marker '{line.strip()}' in line {number}; known "
                "markers are '-- migrate: up', '-- migrate: down' and "
                "'-- migrate: no-transaction'"
            )
        sections[current].append(line)

    up_sql = "\n".join(sections["up"]).strip()
    down_sql = "\n".join(sections["down"]).strip()

    if "up" not in seen:
        raise ValueError(f"Migration {filepath} missing '-- migrate: up' marker")
    if not up_sql:
        raise ValueError(f"Migration {filepath} has empty '-- migrate: up' section")
    if has_statements("\n".join(sections[""])):
        problem("has SQL before the first section marker; that SQL would not run")
    if not has_statements(down_sql):
        logger.warning(f"Migration {filepath} has no '-- migrate: down' section")

    return up_sql, down_sql, no_transaction


def calculate_checksum(content: str) -> str:
    return hashlib.sha256(content.encode("utf-8")).hexdigest()


def read_file(filepath: str) -> str:
    try:
        with open(filepath, "r", encoding="utf-8") as f:
            return f.read()
    except (OSError, UnicodeDecodeError) as e:
        raise RuntimeError(f"Cannot read {filepath}: {e}") from e


def load_migration(entry: Tuple[str, str, str], strict: bool = True) -> Migration:
    mig_id, name, path = entry
    content = read_file(path)
    up, down, no_transaction = parse_migration_sql(content, path, strict=strict)
    return Migration(
        mig_id, name, path, up, down, no_transaction, calculate_checksum(content)
    )


def require_migrations_dir() -> None:
    if not os.path.isdir(MIGRATIONS_DIR):
        raise RuntimeError(
            f"No {MIGRATIONS_DIR}/ directory in {os.getcwd()}. Change to the project "
            "directory, or run 'mg init' to start a new project."
        )


def get_migration_files() -> List[Tuple[str, str, str]]:
    """Return (id, name, path) of every migration, sorted by id as a string."""
    require_migrations_dir()

    leftovers = sorted(glob.glob(os.path.join(MIGRATIONS_DIR, "*.sql.tmp")))
    if leftovers:
        raise RuntimeError(
            f"An 'mg squash' was interrupted and left {', '.join(leftovers)}. Delete "
            "this file, and copy the original files that are missing from "
            f"{MIGRATIONS_DIR}/ back from {MIGRATIONS_DIR}/.squash_backup/."
        )

    migrations = []
    seen: Dict[str, str] = {}
    for path in sorted(glob.glob(os.path.join(MIGRATIONS_DIR, "*.sql"))):
        mig_id, _, rest = os.path.basename(path).partition("_")
        name = rest[: -len(".sql")]
        if not mig_id or not name:
            logger.warning(
                f"Skipping {path}: migration filenames must look like '<id>_<name>.sql'."
            )
            continue
        if not MIGRATION_ID_RE.match(mig_id):
            raise ValueError(
                f"Invalid migration id '{mig_id}' in {path}: ids must be 1-26 "
                "alphanumeric characters."
            )
        if mig_id in seen:
            raise ValueError(
                f"Duplicate migration id '{mig_id}': {seen[mig_id]} and {path}."
            )
        seen[mig_id] = path
        migrations.append((mig_id, name, path))

    if len({len(mig_id) for mig_id in seen}) > 1:
        logger.warning(
            "Migration ids have mixed lengths; ids sort as strings, so e.g. '10' "
            "applies before '2'. Prefer fixed-width ids (`mg create` ULIDs)."
        )

    return sorted(migrations)


def slugify(name: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    if not slug:
        raise ValueError(
            f"The name {name!r} has no letter a-z or digit, so it gives no usable "
            "filename. Choose a name with at least one of them."
        )
    return slug


def one_line(name: str) -> str:
    return " ".join(name.split())


def new_migration_id() -> str:
    new_id = str(ULID())
    existing = get_migration_files()
    if existing and existing[-1][0] >= new_id:
        raise ValueError(
            f"The new id {new_id} would sort before the existing migration "
            f"{existing[-1][2]}, and 'mg apply' would refuse it as out of order. Name "
            "the file by hand with an id that sorts last."
        )
    return new_id
