"""Variables from .env files."""

import errno
import io
import os
import select
import stat
import time
from typing import Dict, List, NamedTuple, Optional, Set

from dotenv import dotenv_values, load_dotenv

from migretti.logging_setup import get_logger

logger = get_logger()

PIPE_TIMEOUT_SECONDS = 10
_PACKAGE_DIRECTORIES = ("site-packages", "dist-packages")
_DATABASE_PREFIX = ("MG_DATABASE_URL", "MG_DB_")


class _Loaded(NamedTuple):
    stored: object
    value: str
    path: str


_paths: List[str] = []
_loaded: Dict[str, _Loaded] = {}
_set_aside: Dict[str, _Loaded] = {}
_pipes: Dict[str, str] = {}
_failed_pipes: Dict[str, Exception] = {}
_warned: Set[str] = set()


def _is_pipe(path: str) -> bool:
    try:
        return stat.S_ISFIFO(os.stat(path).st_mode)
    except OSError:
        return False


def _exists(path: str) -> bool:
    try:
        mode = os.stat(path).st_mode
    except PermissionError:
        return os.path.islink(path)
    except (OSError, ValueError):
        return False
    return stat.S_ISREG(mode) or stat.S_ISFIFO(mode)


def _env_files(start: str, within_project: bool) -> List[str]:
    found: List[str] = []
    directory = os.path.abspath(start)
    while True:
        if within_project and os.path.basename(directory) in _PACKAGE_DIRECTORIES:
            return found
        path = os.path.join(directory, ".env")
        if _exists(path):
            found.append(path)
        parent = os.path.dirname(directory)
        at_repository = os.path.exists(os.path.join(directory, ".git"))
        if parent == directory or (within_project and at_repository):
            return found
        directory = parent


def _read_pipe(path: str) -> str:
    """Read a named pipe to its end. Raises TimeoutError if no writer appears."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        data = b""
        deadline = time.monotonic() + PIPE_TIMEOUT_SECONDS
        while True:
            remaining = deadline - time.monotonic()
            if remaining <= 0 or not select.select([descriptor], [], [], remaining)[0]:
                raise TimeoutError(
                    errno.ETIMEDOUT, f"no data within {PIPE_TIMEOUT_SECONDS} seconds"
                )
            try:
                chunk = os.read(descriptor, 65536)
            except BlockingIOError:
                continue
            if not chunk:
                return data.decode("utf-8")
            data += chunk
    finally:
        os.close(descriptor)


def _load(path: str) -> None:
    if not stat.S_ISFIFO(os.stat(path).st_mode):
        load_dotenv(path)
        return
    if path in _failed_pipes:
        raise _failed_pipes[path]
    if path not in _pipes:
        try:
            _pipes[path] = _read_pipe(path)
        except (OSError, ValueError) as e:
            _failed_pipes[path] = e
            raise
    load_dotenv(stream=io.StringIO(_pipes[path]))


def _stored(name: str) -> Optional[object]:
    """Return the object that os.environ holds, which changes with each assignment."""
    try:
        data: Dict[object, object] = os.environ._data  # type: ignore[attr-defined]
        return data.get(os.environ.encodekey(name))  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        return None


def _keep(name: str, path: str) -> None:
    stored = _stored(name)
    if stored is not None:
        _loaded[name] = _Loaded(stored, os.environ[name], path)


def _take_back() -> Dict[str, _Loaded]:
    """Remove the variables from os.environ that still have the value from a file."""
    taken = {}
    for name, entry in _loaded.items():
        if name in os.environ and _stored(name) is entry.stored:
            taken[name] = entry
            del os.environ[name]
    _loaded.clear()
    return taken


def _put_back(name: str, entry: _Loaded) -> None:
    os.environ[name] = entry.value
    _keep(name, entry.path)


def load_env_file() -> List[str]:
    """Load the .env files from the current directory up to the repository root.

    The search does not leave a site-packages or dist-packages directory.
    Variables that are set already win, then the nearest file. After a change of the
    directory, MG_ variables from files outside the new search are removed again.
    Returns the file that cannot be read, if there is one. The files after it are not
    loaded.
    """
    paths = _env_files(os.getcwd(), within_project=True)
    earlier: Dict[str, _Loaded] = {}
    if paths != _paths:
        earlier = _take_back()
        _set_aside.clear()
        _paths[:] = paths

    unreadable = []
    for path in paths:
        before = set(os.environ)
        try:
            _load(path)
        except (OSError, ValueError) as e:
            unreadable.append(path)
            _warn_unreadable(path, e)
            break
        for name in set(os.environ) - before:
            _keep(name, path)

    for name, entry in earlier.items():
        if name in os.environ:
            continue
        if name.startswith("MG_"):
            _set_aside[name] = entry
        else:
            _put_back(name, entry)
    _warn_ignored_file(paths)
    return unreadable


def restore_database_variables() -> None:
    """Use the database of an earlier directory. For projects that name none."""
    names = [name for name in _set_aside if name.startswith(_DATABASE_PREFIX)]
    for name in names:
        entry = _set_aside.pop(name)
        logger.warning(
            f"This directory names no database. {name} from {entry.path} is used."
        )
        _put_back(name, entry)


def variable_of_another_directory(name: str) -> Optional[str]:
    """Return the .env file outside the present search that set the variable."""
    entry = _loaded.get(name)
    if entry is None or entry.path in _paths or _stored(name) is not entry.stored:
        return None
    return entry.path


def _warn_unreadable(path: str, error: Exception) -> None:
    if path in _warned:
        return
    _warned.add(path)
    reason = "it is not UTF-8 text"
    if isinstance(error, OSError):
        reason = error.strerror or type(error).__name__
    logger.warning(
        f"Cannot read {path}: {reason}. Its variables, for example MG_ENV, are not used."
    )


def _warn_ignored_file(paths: List[str]) -> None:
    """Name the file that releases before 0.11.0 found from the package directory."""
    package_dir = os.path.dirname(os.path.abspath(__file__))
    for path in _env_files(package_dir, within_project=False)[:1]:
        if path in paths or path in _warned:
            continue
        reason = (
            "but migretti does not read it: it is outside the current project. "
            "Releases before 0.11.0 read it."
        )
        if _is_pipe(path):
            logger.warning(f"{path} exists, {reason}")
            _warned.add(path)
            continue
        try:
            values = dotenv_values(path)
        except (OSError, ValueError):
            continue
        names = sorted(n for n in values if n.startswith("MG_") and n not in os.environ)
        if names:
            logger.warning(f"{path} sets {', '.join(names)}, {reason}")
            _warned.add(path)
