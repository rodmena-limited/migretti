import os
import pty
import sys
import threading
import time

import pytest

from migretti import safety


def _stdin(monkeypatch, fd):
    stream = os.fdopen(fd, "r")
    monkeypatch.setattr(sys, "stdin", stream)
    return stream


@pytest.fixture
def pipe(monkeypatch):
    reader, writer = os.pipe()
    stream = _stdin(monkeypatch, reader)
    yield writer
    stream.close()
    try:
        os.close(writer)
    except OSError:
        pass


def test_no_answer_on_an_open_pipe_ends_after_the_limit(pipe, monkeypatch, capsys):
    monkeypatch.setattr(safety, "ANSWER_TIMEOUT_SECONDS", 0.3)
    began = time.monotonic()
    with pytest.raises(SystemExit) as e:
        safety.confirm_or_abort("Go?", assume_yes=False)
    assert e.value.code == 1
    assert 0.25 < time.monotonic() - began < 5
    assert "pass --yes" in capsys.readouterr().out


def test_an_incomplete_line_ends_after_the_limit(pipe, monkeypatch):
    monkeypatch.setattr(safety, "ANSWER_TIMEOUT_SECONDS", 0.3)
    os.write(pipe, b"yes")
    with pytest.raises(SystemExit) as e:
        safety.confirm_or_abort("Go?", assume_yes=False)
    assert e.value.code == 1


@pytest.mark.parametrize("answer", [b"yes\n", b" YES \r\n"])
def test_yes_on_a_pipe_is_accepted(pipe, answer):
    os.write(pipe, answer)
    safety.confirm_or_abort("Go?", assume_yes=False)


def test_yes_without_a_newline_is_accepted_at_the_end_of_the_input(pipe):
    os.write(pipe, b"yes")
    os.close(pipe)
    safety.confirm_or_abort("Go?", assume_yes=False)


@pytest.mark.parametrize(
    "answer", [b"no\n", b"\n", b"y\n", b"\xff\xfe\n", b"yes please\n"]
)
def test_any_other_answer_is_a_refusal(pipe, answer):
    os.write(pipe, answer)
    with pytest.raises(SystemExit) as e:
        safety.confirm_or_abort("Go?", assume_yes=False)
    assert e.value.code == 1


def test_two_questions_read_two_lines(pipe):
    os.write(pipe, b"yes\nyes\nrest")
    safety.confirm_or_abort("One?", assume_yes=False)
    safety.confirm_or_abort("Two?", assume_yes=False)
    assert os.read(sys.stdin.fileno(), 10) == b"rest"


def test_a_missing_stdin_is_a_refusal(monkeypatch, capsys):
    monkeypatch.setattr(sys, "stdin", None)
    with pytest.raises(SystemExit) as e:
        safety.confirm_or_abort("Go?", assume_yes=False)
    assert e.value.code == 1
    assert "pass --yes" in capsys.readouterr().out


def test_yes_flag_does_not_touch_the_input(monkeypatch):
    monkeypatch.setattr(sys, "stdin", None)
    safety.confirm_or_abort("Go?", assume_yes=True)


def test_a_terminal_has_no_time_limit(monkeypatch):
    monkeypatch.setattr(safety, "ANSWER_TIMEOUT_SECONDS", 0.2)
    controller, terminal = pty.openpty()
    stream = _stdin(monkeypatch, terminal)
    timer = threading.Timer(1.0, os.write, (controller, b"yes\n"))
    timer.start()
    began = time.monotonic()
    try:
        safety.confirm_or_abort("Go?", assume_yes=False)
    finally:
        timer.join()
        stream.close()
        os.close(controller)
    assert time.monotonic() - began > 0.9


def test_the_warning_is_ascii(monkeypatch, capsys, pipe):
    os.write(pipe, b"yes\n")

    class Args:
        env = "prod"
        yes = False
        dry_run = True

    safety.check_prod_protection(Args())
    assert capsys.readouterr().out.isascii()
