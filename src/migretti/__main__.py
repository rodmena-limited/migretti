import argparse
import sys
from collections import Counter
from typing import Any

import psycopg

from migretti import __version__
from migretti.config import load_env_file
from migretti.core import (
    apply_migrations,
    fix_migration,
    get_head,
    get_migration_status,
    rollback_migrations,
    verify_checksums,
)
from migretti.logging_setup import get_logger, setup_logging
from migretti.prompt_cmd import cmd_prompt
from migretti.safety import check_prod_protection, confirm_or_abort
from migretti.scaffold import cmd_create, cmd_init
from migretti.seed import cmd_seed
from migretti.squash import cmd_squash

logger = get_logger()

EXIT_PENDING = 3
EXIT_UNFINISHED = 4


def positive_int(value: str) -> int:
    try:
        ivalue = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"'{value}' is not an integer") from None
    if ivalue < 1:
        raise argparse.ArgumentTypeError("steps must be a positive integer (>= 1)")
    return ivalue


def cmd_apply(args: argparse.Namespace) -> None:
    """Apply all pending migrations."""
    check_prod_protection(args)
    apply_migrations(
        env=args.env,
        dry_run=args.dry_run,
        allow_out_of_order=getattr(args, "allow_out_of_order", False),
    )


def cmd_rollback(args: argparse.Namespace) -> None:
    """Rollback migrations."""
    check_prod_protection(args)
    if args.steps > 1 and not args.dry_run:
        confirm_or_abort(
            f"Roll back up to {args.steps} migrations?",
            assume_yes=getattr(args, "yes", False),
        )
    rollback_migrations(
        steps=args.steps,
        env=args.env,
        dry_run=args.dry_run,
        allow_missing_down=getattr(args, "allow_missing_down", False),
    )


def cmd_up(args: argparse.Namespace) -> None:
    """Apply the next pending migration."""
    check_prod_protection(args)
    apply_migrations(
        limit=1,
        env=args.env,
        dry_run=args.dry_run,
        allow_out_of_order=getattr(args, "allow_out_of_order", False),
    )


def cmd_down(args: argparse.Namespace) -> None:
    """Rollback the last applied migration."""
    check_prod_protection(args)
    rollback_migrations(
        steps=1,
        env=args.env,
        dry_run=args.dry_run,
        allow_missing_down=getattr(args, "allow_missing_down", False),
    )


def cmd_fix(args: argparse.Namespace) -> None:
    """Repair the recorded state of a migration after a partial failure."""
    check_prod_protection(args)
    fix_migration(
        args.id,
        mark_applied=args.applied,
        env=args.env,
    )


def cmd_status(args: argparse.Namespace) -> None:
    """Show migration status."""
    try:
        status_list = get_migration_status(env=args.env, include_missing=True)
    except Exception as e:
        logger.error(f"Error getting status: {e}")
        sys.exit(1)
    with_file = [s for s in status_list if s.get("file") != "missing"]
    counts = Counter(s["status"] for s in with_file)
    print(f"Total migrations: {len(with_file)}")
    print(f"Applied: {counts.pop('applied', 0)}")
    print(f"Pending: {counts.pop('pending', 0)}")
    for status, count in sorted(counts.items()):
        print(f"{status.replace('_', ' ').capitalize()}: {count}")
    if len(with_file) < len(status_list):
        print(f"In the history without a file: {len(status_list) - len(with_file)}")
    if getattr(args, "check", False):
        states = {s["status"] for s in status_list}
        if states - {"applied", "pending"}:
            sys.exit(EXIT_UNFINISHED)
        if "pending" in states:
            sys.exit(EXIT_PENDING)


def cmd_list(args: argparse.Namespace) -> None:
    """List all migrations."""
    try:
        status_list = get_migration_status(env=args.env, include_missing=True)
        if not status_list:
            print("No migrations found.")
            return

        print(f"{'ID':<26} | {'Status':<10} | {'Name'}")
        print("-" * 60)
        for item in status_list:
            note = " (file missing)" if item.get("file") == "missing" else ""
            print(f"{item['id']:<26} | {item['status']:<10} | {item['name']}{note}")
    except Exception as e:
        logger.error(f"Error listing migrations: {e}")
        sys.exit(1)


def cmd_head(args: argparse.Namespace) -> None:
    """Show current schema version."""
    try:
        head = get_head(env=args.env)
        if head:
            print(f"Current Head: {head['id']}")
            print(f"Name: {head['name']}")
            print(f"Applied At: {head['applied_at']}")
        else:
            print("No migrations applied.")
    except Exception as e:
        logger.error(f"Error getting head: {e}")
        sys.exit(1)


def cmd_verify(args: argparse.Namespace) -> None:
    """Verify applied migrations checksums."""
    try:
        if verify_checksums(env=args.env):
            print("Verification Successful: All applied migrations match.")
        else:
            print("Verification Failed: Checksum mismatches found. Check logs.")
            sys.exit(1)
    except Exception as e:
        logger.error(f"Error verifying checksums: {e}")
        sys.exit(1)


def _add_shared_options(parser: argparse.ArgumentParser, for_subcommand: bool) -> None:
    """Register --env, --json-log and --verbose.

    The root parser and every subcommand have them. The subcommand copies default to
    SUPPRESS because argparse would otherwise overwrite the value of the root parser.
    """
    default: Any = argparse.SUPPRESS if for_subcommand else None
    flag_default: Any = argparse.SUPPRESS if for_subcommand else False
    parser.add_argument(
        "--env", default=default, help="Environment profile to use (e.g. dev, prod)"
    )
    parser.add_argument(
        "--json-log",
        action="store_true",
        default=flag_default,
        help="Output logs in JSON format",
    )
    parser.add_argument(
        "--verbose",
        "-v",
        action="store_true",
        default=flag_default,
        help="Verbose logging",
    )


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="migretti - Database Migration Tool")
    parser.add_argument(
        "--version", action="version", version=f"migretti {__version__}"
    )
    _add_shared_options(parser, for_subcommand=False)

    subparsers = parser.add_subparsers(dest="command", help="Available commands")

    def add_command(name: str, help_text: str) -> argparse.ArgumentParser:
        sub = subparsers.add_parser(name, help=help_text)
        _add_shared_options(sub, for_subcommand=True)
        return sub

    parser_init = add_command("init", "Initialize a new migration project")
    parser_init.set_defaults(func=cmd_init)

    parser_create = add_command("create", "Create a new migration script")
    parser_create.add_argument("name", help="Name of the migration")
    parser_create.set_defaults(func=cmd_create)

    parser_apply = add_command("apply", "Apply all pending migrations")
    parser_apply.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute SQL inside a rolled-back transaction instead of applying",
    )
    parser_apply.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    parser_apply.add_argument(
        "--allow-out-of-order",
        action="store_true",
        help="Apply pending migrations that sort before already-applied ones",
    )
    parser_apply.set_defaults(func=cmd_apply)

    parser_rollback = add_command("rollback", "Rollback migrations")
    parser_rollback.add_argument(
        "steps",
        type=positive_int,
        nargs="?",
        default=1,
        help="Number of steps to rollback (default: 1)",
    )
    parser_rollback.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute rollback SQL inside a rolled-back transaction instead of applying",
    )
    parser_rollback.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    parser_rollback.add_argument(
        "--allow-missing-down",
        action="store_true",
        help="Allow rolling back migrations that have no down SQL (removes history only)",
    )
    parser_rollback.set_defaults(func=cmd_rollback)

    parser_status = add_command("status", "Show migration status")
    parser_status.add_argument(
        "--check",
        action="store_true",
        help=(
            f"Exit with status {EXIT_PENDING} if a migration is pending, and with "
            f"{EXIT_UNFINISHED} if one did not finish"
        ),
    )
    parser_status.set_defaults(func=cmd_status)

    parser_list = add_command("list", "List all migrations")
    parser_list.set_defaults(func=cmd_list)

    parser_up = add_command("up", "Apply the next pending migration")
    parser_up.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute SQL inside a rolled-back transaction instead of applying",
    )
    parser_up.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    parser_up.add_argument(
        "--allow-out-of-order",
        action="store_true",
        help="Apply pending migrations that sort before already-applied ones",
    )
    parser_up.set_defaults(func=cmd_up)

    parser_down = add_command("down", "Rollback the last applied migration")
    parser_down.add_argument(
        "--dry-run",
        action="store_true",
        help="Execute rollback SQL inside a rolled-back transaction instead of applying",
    )
    parser_down.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    parser_down.add_argument(
        "--allow-missing-down",
        action="store_true",
        help="Allow rolling back migrations that have no down SQL (removes history only)",
    )
    parser_down.set_defaults(func=cmd_down)

    parser_fix = add_command(
        "fix", "Repair the recorded state of a migration after a partial failure"
    )
    parser_fix.add_argument("id", help="Migration id to fix")
    fix_group = parser_fix.add_mutually_exclusive_group(required=True)
    fix_group.add_argument(
        "--applied",
        action="store_true",
        help="Mark as applied (you completed the change by hand)",
    )
    fix_group.add_argument(
        "--remove",
        action="store_true",
        help="Remove from history so it is pending again (you undid the change by hand)",
    )
    parser_fix.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    parser_fix.set_defaults(func=cmd_fix)

    parser_head = add_command("head", "Show current schema version")
    parser_head.set_defaults(func=cmd_head)

    parser_verify = add_command("verify", "Verify applied migration checksums")
    parser_verify.set_defaults(func=cmd_verify)

    parser_prompt = add_command("prompt", "Show instructions for AI agents")
    parser_prompt.set_defaults(func=cmd_prompt)

    parser_seed = add_command("seed", "Manage data seeding")
    parser_seed.add_argument(
        "--yes", "-y", action="store_true", help="Skip confirmation prompts"
    )
    seed_subparsers = parser_seed.add_subparsers(dest="seed_command")

    parser_seed.set_defaults(func=cmd_seed)

    seed_create = seed_subparsers.add_parser("create", help="Create a new seed file")
    seed_create.add_argument("name", help="Name of the seed script")
    seed_create.set_defaults(func=cmd_seed)

    parser_squash = add_command("squash", "Squash pending migrations")
    parser_squash.add_argument("name", help="Name of the new squashed migration")
    parser_squash.add_argument(
        "--dry-run", action="store_true", help="Preview squash without making changes"
    )
    parser_squash.add_argument(
        "--allow-missing-down",
        action="store_true",
        help="Squash migrations that have no down SQL",
    )
    parser_squash.set_defaults(func=cmd_squash)

    return parser


def main() -> None:
    parser = build_parser()
    args = parser.parse_args()

    setup_logging(
        json_format=getattr(args, "json_log", False),
        verbose=getattr(args, "verbose", False),
    )

    if hasattr(args, "func"):
        try:
            load_env_file()
            args.func(args)
        except KeyboardInterrupt:
            logger.error("Interrupted.")
            sys.exit(130)
        except (RuntimeError, ValueError, OSError, psycopg.Error) as e:
            logger.error(str(e))
            logger.debug("Details:", exc_info=True)
            sys.exit(1)
        except Exception as e:
            logger.critical(f"Unhandled error: {e}", exc_info=True)
            sys.exit(1)
    else:
        parser.print_help()


if __name__ == "__main__":
    main()
