import argparse
import os
import sys

from migretti.config import CONFIG_FILENAME
from migretti.files import MIGRATIONS_DIR, new_migration_id, one_line, slugify
from migretti.io_utils import atomic_write
from migretti.logging_setup import get_logger

logger = get_logger()

DEFAULT_CONFIG = """database:
  host: localhost
  port: 5432
  user: postgres
  password: password
  dbname: my_database

envs:
  dev:
    database:
      host: localhost
      port: 5432
      user: postgres
      password: password
      dbname: my_app_dev
  prod:
    database:
      host: db.prod.example.com
      port: 5432
      user: dbuser
      password: securepassword
      dbname: my_app_prod
"""

MIGRATION_TEMPLATE = """-- migration: {name}
-- id: {id}

-- migrate: up


-- migrate: down

"""


def cmd_init(args: argparse.Namespace) -> None:
    """Initialize a new migration project."""
    if os.path.exists(CONFIG_FILENAME):
        logger.error(f"{CONFIG_FILENAME} already exists.")
        return
    try:
        with atomic_write(CONFIG_FILENAME, exclusive=True, private=True) as f:
            f.write(DEFAULT_CONFIG)
        print(f"Created {CONFIG_FILENAME}")
        if os.path.isdir(MIGRATIONS_DIR):
            print(f"{MIGRATIONS_DIR}/ directory already exists")
        else:
            os.makedirs(MIGRATIONS_DIR)
            print(f"Created {MIGRATIONS_DIR}/ directory")
    except OSError as e:
        logger.error(f"Failed to initialize the project: {e}")
        sys.exit(1)


def cmd_create(args: argparse.Namespace) -> None:
    """Create a new migration script."""
    name = one_line(args.name)
    if not os.path.isdir(MIGRATIONS_DIR):
        logger.error(f"{MIGRATIONS_DIR} directory not found. Run 'mg init' first.")
        sys.exit(1)

    slug = slugify(name)
    migration_id = new_migration_id()
    filepath = os.path.join(MIGRATIONS_DIR, f"{migration_id}_{slug}.sql")
    try:
        with atomic_write(filepath, exclusive=True) as f:
            f.write(MIGRATION_TEMPLATE.format(name=name, id=migration_id))
    except OSError as e:
        logger.error(f"Failed to create migration file: {e}")
        sys.exit(1)
    print(f"Created {filepath}")
