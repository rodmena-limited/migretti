"""Variables from .env files."""

import errno
import io
import os
import select
import stat
import time
from typing import Dict, List, NamedTuple, Optional, Set, Tuple, Union

from dotenv import dotenv_values, load_dotenv

from migretti.logging_setup import get_logger

logger = get_logger()

PIPE_TIMEOUT_SECONDS = 10
_PACKAGE_DIRECTORIES = ("site-packages", "dist-packages")


class _Loaded(NamedTuple):
    stored: object
    path: str
    directory: str


_loaded: Dict[str, _Loaded] = {}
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


def _content(path: str) -> Union[str, io.StringIO]:
    """Return what python-dotenv can read: the path, or the text of a named pipe."""
    if not stat.S_ISFIFO(os.stat(path).st_mode):
        return path
    if path in _failed_pipes:
        raise _failed_pipes[path]
    if path not in _pipes:
        try:
            _pipes[path] = _read_pipe(path)
        except (OSError, ValueError) as e:
            _failed_pipes[path] = e
            raise
    return io.StringIO(_pipes[path])


def _load(path: str) -> None:
    content = _content(path)
    if isinstance(content, str):
        load_dotenv(content)
    else:
        load_dotenv(stream=content)


def _values(path: str) -> Dict[str, Optional[str]]:
    content = _content(path)
    if isinstance(content, str):
        return dotenv_values(content)
    return dotenv_values(stream=content)


def _stored(name: str) -> Optional[object]:
    """Return the object that os.environ holds, which changes with each assignment."""
    try:
        data: Dict[object, object] = os.environ._data  # type: ignore[attr-defined]
        return data.get(os.environ.encodekey(name))  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        return None


def load_env_file() -> List[str]:
    """Load the .env files from the current directory up to the repository root.

    The search does not leave a site-packages or dist-packages directory.
    Variables that are set already win, then the nearest file.
    Returns the file that cannot be read, if there is one. The files after it are not
    loaded.
    """
    directory = os.getcwd()
    paths = _env_files(directory, within_project=True)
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
            _loaded[name] = _Loaded(_stored(name), path, directory)
    _warn_ignored_file(paths)
    return unreadable


def variables_of_other_projects() -> Tuple[Dict[str, str], Set[str]]:
    """Compare the environment with the .env files of the current directory.

    Returns two results. The first one contains each variable that migretti loaded in
    another directory and that has another value here or none, with the path of its file.
    The second one contains the names that the .env files of this directory set. Both are
    empty as long as the directory does not change.
    """
    directory = os.getcwd()
    earlier = {
        name: entry.path
        for name, entry in _loaded.items()
        if entry.directory != directory
        and entry.stored is not None
        and _stored(name) is entry.stored
    }
    if not earlier:
        return {}, set()
    here: Dict[str, str] = {}
    for path in _env_files(directory, within_project=True):
        try:
            values = _values(path)
        except (OSError, ValueError):
            break
        for name, value in values.items():
            if value is not None:
                here.setdefault(name, value)
    foreign = {
        name: path
        for name, path in earlier.items()
        if here.get(name) != os.environ.get(name)
    }
    return foreign, set(here)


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
