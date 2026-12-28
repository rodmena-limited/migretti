import argparse
import glob
import os
import sys
from typing import List, Optional

from migretti.core import locked_connection
from migretti.files import one_line, read_file, slugify
from migretti.io_utils import atomic_write
from migretti.logging_setup import get_logger
from migretti.runner import run_seed
from migretti.safety import check_prod_protection
from migretti.sql_split import transactional_script

logger = get_logger()

SEEDS_DIR = "seeds"


def get_seed_files() -> List[str]:
    return sorted(glob.glob(os.path.join(SEEDS_DIR, "*.sql")))


def run_seeds(env: Optional[str] = None) -> None:
    """Run every seed file, each in its own transaction, under the advisory lock."""
    seeds = get_seed_files()
    if not seeds:
        logger.info(f"No seed files found in {SEEDS_DIR}/")
        return

    scripts = [(s, transactional_script(read_file(s), f"Seed {s}")) for s in seeds]
    with locked_connection(env) as conn:
        for seed_file, script in scripts:
            logger.info(f"Running seed: {seed_file}")
            try:
                run_seed(conn, script)
            except Exception as e:
                logger.error(f"Failed to run seed {seed_file}: {e}")
                raise
            logger.info(f"Completed seed: {seed_file}")


def create_seed(name: str) -> None:
    filepath = os.path.join(SEEDS_DIR, f"{slugify(name)}.sql")
    try:
        os.makedirs(SEEDS_DIR, exist_ok=True)
        with atomic_write(filepath, exclusive=True) as f:
            f.write(f"-- Seed: {one_line(name)}\n\nINSERT INTO ...\n")
    except OSError as e:
        logger.error(f"Failed to create seed file: {e}")
        sys.exit(1)
    print(f"Created {filepath}")


def cmd_seed(args: argparse.Namespace) -> None:
    """Run the seed files, or create one."""
    if getattr(args, "seed_command", None) == "create":
        create_seed(args.name)
        return
    check_prod_protection(args)
    run_seeds(env=getattr(args, "env", None))
