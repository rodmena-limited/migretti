import os
import uuid
from contextlib import contextmanager
from typing import Generator, TextIO


@contextmanager
def atomic_write(
    filepath: str, *, exclusive: bool = False, private: bool = False
) -> Generator[TextIO, None, None]:
    """Write to a temporary file and move it to filepath when the block succeeds.

    exclusive: raise FileExistsError if filepath exists.
    private: create the file with mode 0600; otherwise the umask applies.
    """
    if exclusive and os.path.exists(filepath):
        raise FileExistsError(f"File '{filepath}' already exists.")

    temp_path = f"{os.path.abspath(filepath)}.{uuid.uuid4().hex}"
    fd = os.open(
        temp_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600 if private else 0o666
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            yield f
            f.flush()
            os.fsync(f.fileno())
        if exclusive:
            _move_exclusive(temp_path, filepath)
        else:
            os.replace(temp_path, filepath)
    finally:
        if os.path.exists(temp_path):
            os.remove(temp_path)


def _move_exclusive(temp_path: str, filepath: str) -> None:
    try:
        os.link(temp_path, filepath)
    except FileExistsError:
        raise FileExistsError(f"File '{filepath}' already exists.") from None
    except (OSError, AttributeError, NotImplementedError):
        if os.path.exists(filepath):
            raise FileExistsError(f"File '{filepath}' already exists.") from None
        os.replace(temp_path, filepath)
