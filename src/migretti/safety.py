import argparse
import os
import sys

PRODUCTION_NAMES = ("prod", "production", "live")


def check_prod_protection(args: argparse.Namespace) -> None:
    """Ask for confirmation if the profile has a production name.

    Dry runs are included because they execute the SQL and roll it back.
    """
    env = getattr(args, "env", None) or os.getenv("MG_ENV") or "default"
    if env.strip().lower() not in PRODUCTION_NAMES:
        return
    note = (
        " (dry run: SQL is still executed and rolled back)"
        if getattr(args, "dry_run", False)
        else ""
    )
    if not getattr(args, "yes", False):
        print(
            f"⚠️  WARNING: You are about to run this operation against the '{env}' "
            f"environment!{note}"
        )
    confirm_or_abort(
        "Are you sure you want to continue?", assume_yes=getattr(args, "yes", False)
    )


def confirm_or_abort(prompt: str, assume_yes: bool) -> None:
    """Return if the user types yes; exit with status 1 for any other answer."""
    if assume_yes:
        return
    try:
        response = input(prompt + " (yes/no): ")
    except (EOFError, KeyboardInterrupt):
        print(
            "\nNo interactive confirmation available; pass --yes to proceed without "
            "prompting."
        )
        sys.exit(1)
    if response.strip().lower() != "yes":
        print("Operation cancelled.")
        sys.exit(1)
