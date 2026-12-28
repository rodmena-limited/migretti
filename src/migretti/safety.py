import argparse
import builtins
import os
import signal
import sys
import threading
import types
from typing import Optional

PRODUCTION_NAMES = ("prod", "production", "live")
ANSWER_TIMEOUT_SECONDS = 60


def is_production(env: Optional[str]) -> bool:
    return (env or "").strip().lower() in PRODUCTION_NAMES


def check_prod_protection(args: argparse.Namespace) -> None:
    """Ask for confirmation if the profile has a production name.

    Dry runs are included because they execute the SQL and roll it back.
    """
    env = getattr(args, "env", None) or os.getenv("MG_ENV") or "default"
    if not is_production(env):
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


def _can_limit_wait() -> bool:
    """True if a timer can end the wait and no person or other program needs it."""
    stdin = sys.stdin
    if stdin is not sys.__stdin__ or stdin is None or stdin.isatty():
        return False
    return (
        hasattr(signal, "setitimer")
        and isinstance(builtins.input, types.BuiltinFunctionType)
        and threading.current_thread() is threading.main_thread()
        and signal.getitimer(signal.ITIMER_REAL)[0] == 0
        and signal.getsignal(signal.SIGALRM) is not None
    )


def _end_wait(signum: int, frame: Optional[types.FrameType]) -> None:
    raise TimeoutError


def _ask(prompt: str) -> str:
    if sys.stdin is None or getattr(sys.stdin, "closed", False):
        raise EOFError
    if not _can_limit_wait():
        return input(prompt)
    previous = signal.signal(signal.SIGALRM, _end_wait)
    try:
        signal.setitimer(signal.ITIMER_REAL, ANSWER_TIMEOUT_SECONDS)
        return input(prompt)
    finally:
        signal.setitimer(signal.ITIMER_REAL, 0)
        signal.signal(signal.SIGALRM, previous)


def confirm_or_abort(prompt: str, assume_yes: bool) -> None:
    """Return if the user types yes; exit with status 1 for any other answer.

    Without a terminal the answer must arrive within ANSWER_TIMEOUT_SECONDS. There is no
    limit on Windows, outside the main thread, or if the program has a timer of its own.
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
    except UnicodeDecodeError:
        response = ""
    except (EOFError, KeyboardInterrupt):
        print(
            "\nNo interactive confirmation available; pass --yes to proceed without "
            "prompting."
        )
        sys.exit(1)
    if response.strip().lower() != "yes":
        print("Operation cancelled.")
        sys.exit(1)
