import argparse
import os
import select
import sys
import time

PRODUCTION_NAMES = ("prod", "production", "live")
ANSWER_TIMEOUT_SECONDS = 60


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
            f"WARNING: You are about to run this operation against the '{env}' "
            f"environment!{note}"
        )
    confirm_or_abort(
        "Are you sure you want to continue?", assume_yes=getattr(args, "yes", False)
    )


def _read_line(fd: int, seconds: float) -> str:
    """Read one line and leave the bytes after it in the input.

    Raises EOFError if the input ends without data, and TimeoutError if the line is
    not complete in time.
    """
    deadline = time.monotonic() + seconds
    line = b""
    while not line.endswith(b"\n"):
        remaining = max(0.0, deadline - time.monotonic())
        if not select.select([fd], [], [], remaining)[0]:
            raise TimeoutError
        char = os.read(fd, 1)
        if not char:
            if not line:
                raise EOFError
            break
        line += char
    return line.decode("utf-8", "replace")


def _ask(prompt: str) -> str:
    stdin = sys.stdin
    if stdin is None or getattr(stdin, "closed", False):
        raise EOFError
    try:
        fd = -1 if stdin.isatty() else stdin.fileno()
        if fd >= 0:
            select.select([fd], [], [], 0)
    except (AttributeError, OSError, ValueError):
        fd = -1
    if fd < 0:
        return input(prompt)
    print(prompt, end="", flush=True)
    return _read_line(fd, ANSWER_TIMEOUT_SECONDS)


def confirm_or_abort(prompt: str, assume_yes: bool) -> None:
    """Return if the user types yes; exit with status 1 for any other answer.

    Without a terminal the answer must arrive within ANSWER_TIMEOUT_SECONDS.
    """
    if assume_yes:
        return
    try:
        response = _ask(prompt + " (yes/no): ")
    except TimeoutError:
        print(
            f"\nNo answer within {ANSWER_TIMEOUT_SECONDS} seconds; pass --yes to "
            "proceed without prompting."
        )
        sys.exit(1)
    except (EOFError, KeyboardInterrupt):
        print(
            "\nNo interactive confirmation available; pass --yes to proceed without "
            "prompting."
        )
        sys.exit(1)
    if response.strip().lower() != "yes":
        print("Operation cancelled.")
        sys.exit(1)
