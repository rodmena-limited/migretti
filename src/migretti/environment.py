"""Variables from .env files."""

import errno
import io
import os
import re
import select
import stat
import time
from typing import Dict, Iterable, List, NamedTuple, Optional, Set, Union

from dotenv import dotenv_values, load_dotenv

from migretti.logging_setup import get_logger

logger = get_logger()

PIPE_TIMEOUT_SECONDS = 10
_PACKAGE_DIRECTORIES = ("site-packages", "dist-packages")
_REFERENCE = re.compile(r"\$\{([^}:]*)(?::-([^}]*))?\}")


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
    """Read a named pipe to its end. Raises OSError if it delivers no data."""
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
            if not chunk and not data:
                raise OSError(errno.EPIPE, "the named pipe was closed without data")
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


def _own_values(path: str, environ: Dict[str, str]) -> Dict[str, str]:
    """Return what a .env file adds to these variables."""
    content = _content(path)
    if isinstance(content, str):
        raw = dotenv_values(content, interpolate=False)
    else:
        raw = dotenv_values(stream=content, interpolate=False)
    values: Dict[str, str] = {}

    def resolve(match: "re.Match[str]") -> str:
        name = match.group(1)
        return environ.get(name, values.get(name, match.group(2) or ""))

    for name, value in raw.items():
        if value is not None:
            values[name] = _REFERENCE.sub(resolve, value)
    return {name: value for name, value in values.items() if name not in environ}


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


def _is_unchanged(name: str) -> bool:
    """True if the variable still has the value that migretti loaded."""
    entry = _loaded.get(name)
    return entry is not None and entry.stored is not None and _stored(name) is entry.stored


def loaded_elsewhere() -> Dict[str, str]:
    """Return the variables that migretti loaded in another directory, with their files."""
    directory = os.getcwd()
    return {
        name: entry.path
        for name, entry in _loaded.items()
        if entry.directory != directory and _is_unchanged(name)
    }


def environment_without(names: Iterable[str]) -> Dict[str, str]:
    """Return the environment as it would be if the given variables were never loaded.

    The .env files of the current directory are read again for this result.
    """
    directory = os.getcwd()
    removed = set(names)
    removed.update(
        name
        for name, entry in _loaded.items()
        if entry.directory == directory and _is_unchanged(name)
    )
    environ = {name: value for name, value in os.environ.items() if name not in removed}
    for path in _env_files(directory, within_project=True):
        try:
            environ.update(_own_values(path, environ))
        except (OSError, ValueError):
            break
    return environ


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
