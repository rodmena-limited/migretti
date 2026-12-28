"""Variables from .env files."""

import errno
import io
import os
import re
import select
import stat
import threading
import time
from typing import Dict, Iterable, List, Mapping, NamedTuple, Optional, Set, Tuple

from dotenv import dotenv_values, load_dotenv

from migretti.logging_setup import get_logger

logger = get_logger()

PIPE_TIMEOUT_SECONDS = 10
_PACKAGE_DIRECTORIES = ("site-packages", "dist-packages")
SWITCH = "PYTHON_DOTENV_DISABLED"
_REFERENCE = re.compile(r"\$\{([^}:]*)(?::-([^}]*))?\}")


_Assignments = List[Tuple[str, Optional[str]]]


class _File(NamedTuple):
    current: _Assignments
    effective: _Assignments


class _Loaded(NamedTuple):
    stored: object
    path: str
    directory: str


_loaded: Dict[str, _Loaded] = {}
_files: Dict[str, _File] = {}
_searched: Dict[str, Set[str]] = {}
_lock = threading.RLock()
_pipes: Dict[str, str] = {}
_failed_pipes: Dict[str, Exception] = {}
_warned: Set[str] = set()


def _replace_lock() -> None:
    global _lock
    _lock = threading.RLock()


if hasattr(os, "register_at_fork"):
    os.register_at_fork(after_in_child=_replace_lock)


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


def _text(path: str) -> str:
    """Return the content of a file, or that of a named pipe from its first read."""
    if not stat.S_ISFIFO(os.stat(path).st_mode):
        with open(path, encoding="utf-8") as f:
            return f.read()
    if path in _failed_pipes:
        raise _failed_pipes[path]
    if path not in _pipes:
        try:
            _pipes[path] = _read_pipe(path)
        except (OSError, ValueError) as e:
            _failed_pipes[path] = e
            raise
    return _pipes[path]


def _assignments(text: str) -> _Assignments:
    """Return the names and values of a .env file in order, also repeated names."""
    try:
        from dotenv.parser import parse_stream
    except ImportError:
        values = dotenv_values(stream=io.StringIO(text), interpolate=False)
        return list(values.items())
    return [(b.key, b.value) for b in parse_stream(io.StringIO(text)) if b.key]


def _own_values(path: str, environ: Dict[str, str]) -> Dict[str, str]:
    """Return what a loaded .env file adds to these variables."""
    values: Dict[str, Optional[str]] = {}

    def resolve(match: "re.Match[str]") -> str:
        name = match.group(1)
        return environ.get(name, values.get(name, match.group(2))) or ""

    for name, value in _files[path].effective:
        values[name] = value and _REFERENCE.sub(resolve, value)
    return {n: v for n, v in values.items() if v is not None and n not in environ}


def _stored(name: str) -> Optional[object]:
    """Return the object that os.environ holds, which changes with each assignment."""
    try:
        data: Dict[object, object] = os.environ._data  # type: ignore[attr-defined]
        return data.get(os.environ.encodekey(name))  # type: ignore[attr-defined]
    except (AttributeError, TypeError):
        return None


def _is_disabled(environ: Mapping[str, str]) -> bool:
    """True if python-dotenv loads nothing. Releases before 1.2.0 have no switch."""
    value = environ.get(SWITCH)
    if not value:
        return False
    if value != os.environ.get(SWITCH):
        return value.casefold() in ("1", "true", "t", "yes", "y")
    return load_dotenv(stream=io.StringIO("MIGRETTI")) is False


def load_env_file() -> List[str]:
    """Load the .env files from the current directory up to the repository root.

    The search does not leave a site-packages or dist-packages directory.
    Variables that are set already win, then the nearest file.
    Returns the file that cannot be read, if there is one. The files after it are not
    loaded.
    """
    with _lock:
        directory = os.getcwd()
        paths = _env_files(directory, within_project=True)
        _searched.setdefault(directory, set()).update(paths)
        unreadable = []
        for path in paths:
            if _is_disabled(os.environ) and SWITCH not in loaded_elsewhere():
                break
            before = set(os.environ)
            try:
                text = _text(path)
                assignments = _assignments(text)
                new = [item for item in assignments if item[0] not in before]
                if any("\x00" in f"{name}{value}" for name, value in new):
                    raise ValueError("NUL character")
                load_dotenv(stream=io.StringIO(text))
            except (OSError, ValueError) as e:
                unreadable.append(path)
                _warn_unreadable(path, e)
                break
            added = set(os.environ) - before
            _remember(path, assignments, added)
            for name in added:
                _loaded[name] = _Loaded(_stored(name), path, directory)
        _warn_ignored_file(paths)
        return unreadable


def _remember(path: str, assignments: _Assignments, added: Set[str]) -> None:
    """Keep the values that are in use, and the current ones of all other names."""
    kept = {name for name, entry in _in_use().items() if entry.path == path} - added
    old = _files.get(path)
    if old is None or not kept:
        _files[path] = _File(assignments, assignments)
    elif added or old.current != assignments:
        names = {name for name, _ in assignments} | kept
        gone: _Assignments = [(n, None) for n, _ in old.effective if n not in names]
        changed = [(n, value) for n, value in assignments if n not in kept]
        _files[path] = _File(assignments, old.effective + gone + changed)


def _in_use() -> Dict[str, _Loaded]:
    """Return the variables that still have the value that migretti loaded."""
    return {
        name: entry
        for name, entry in _loaded.items()
        if entry.stored is not None and _stored(name) is entry.stored
    }


def loaded_elsewhere() -> Dict[str, str]:
    """Return the variables that migretti loaded in another directory, with their files."""
    directory = os.getcwd()
    return {
        name: entry.path
        for name, entry in _in_use().items()
        if entry.directory != directory
    }


def environment_without(names: Iterable[str]) -> Dict[str, str]:
    """Return the environment as it would be if the given variables were never loaded.

    The .env files of this directory count with the content that migretti loaded.
    """
    directory = os.getcwd()
    in_use = _in_use()
    removed = set(names)
    removed.update(n for n, entry in in_use.items() if entry.directory == directory)
    environ = {name: value for name, value in os.environ.items() if name not in removed}
    searched = _searched.get(directory, set())
    paths = {entry.path for entry in in_use.values() if entry.path in searched}
    paths.update(_env_files(directory, within_project=True))
    for path in sorted(paths, key=len, reverse=True):
        if path not in _files or _is_disabled(environ):
            break
        environ.update(_own_values(path, environ))
    return environ


def _warn_unreadable(path: str, error: Exception) -> None:
    if path in _warned:
        return
    _warned.add(path)
    reason = "it contains a NUL character"
    if isinstance(error, UnicodeError):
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
