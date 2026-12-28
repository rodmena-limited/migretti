"""Split an SQL script into statements by the scanning rules of psql (psqlscan.l)."""

import re
from dataclasses import dataclass
from typing import Iterator, List, Optional, Tuple

_IDENT_START = r"A-Za-z_\x80-\U0010ffff"

_TOKEN = re.compile(
    rf"""
      (?P<line_comment>--[^\n\r]*)
    | (?P<block_comment>/\*)
    | (?P<escape_string>[eE]')
    | (?P<string>')
    | (?P<quoted_ident>")
    | (?P<dollar>\$(?:[{_IDENT_START}][{_IDENT_START}0-9]*)?\$)
    | (?P<word>[{_IDENT_START}][{_IDENT_START}0-9$]*)
    | (?P<number>[0-9][0-9A-Za-z_.]*)
    | (?P<open>\()
    | (?P<close>\))
    | (?P<semicolon>;)
    | (?P<other>\S)
    """,
    re.VERBOSE,
)
_COMMENT_EDGE = re.compile(r"/\*|\*/")
_ESCAPE_STRING_REST = re.compile(r"[^'\\]*(?:(?:\\.|'')[^'\\]*)*'", re.DOTALL)
_STRING_CONTINUES = re.compile(r"(?:[ \t\f\v]|--[^\n\r]*)*[\n\r](?:\s|--[^\n\r]*[\n\r])*'")

_ROUTINE_PREFIXES = (
    ("create", "function"),
    ("create", "procedure"),
    ("create", "or", "replace", "function"),
    ("create", "or", "replace", "procedure"),
)
_KEPT_WORDS = 6


@dataclass(frozen=True)
class Statement:
    text: str
    start: int
    end: int
    words: Tuple[str, ...]


def _skip_block_comment(sql: str, pos: int) -> int:
    depth = 1
    while depth:
        edge = _COMMENT_EDGE.search(sql, pos)
        if edge is None:
            return len(sql)
        depth += 1 if edge.group() == "/*" else -1
        pos = edge.end()
    return pos


def _skip_escape_string(sql: str, pos: int) -> int:
    while True:
        rest = _ESCAPE_STRING_REST.match(sql, pos)
        if rest is None:
            return len(sql)
        pos = rest.end()
        more = _STRING_CONTINUES.match(sql, pos)
        if more is None:
            return pos
        pos = more.end()


def _skip_until(sql: str, closer: str, pos: int) -> int:
    found = sql.find(closer, pos)
    return len(sql) if found < 0 else found + len(closer)


def _skip_quoted(sql: str, kind: str, opener: str, pos: int) -> int:
    if kind == "block_comment":
        return _skip_block_comment(sql, pos)
    if kind == "escape_string":
        return _skip_escape_string(sql, pos)
    if kind == "string":
        return _skip_until(sql, "'", pos)
    if kind == "quoted_ident":
        return _skip_until(sql, '"', pos)
    return _skip_until(sql, opener, pos)


_QUOTED = {"block_comment", "escape_string", "string", "quoted_ident", "dollar"}


def split_statements(sql: str) -> List[Statement]:
    return list(_scan(sql))


def has_statements(sql: str) -> bool:
    return next(_scan(sql), None) is not None


def _scan(sql: str) -> Iterator[Statement]:
    words: List[str] = []
    first: Optional[int] = None
    previous_word = ""
    parens = 0
    body_depth = 0
    pos = 0

    while True:
        token = _TOKEN.search(sql, pos)
        if token is None:
            break
        kind = token.lastgroup or ""
        pos = token.end()
        if kind == "line_comment":
            continue
        if kind in _QUOTED:
            pos = _skip_quoted(sql, kind, token.group(), pos)
            if kind == "block_comment":
                continue

        if kind == "semicolon" and parens == 0 and body_depth == 0:
            if first is not None:
                yield Statement(
                    sql[first : token.start()], first, token.start(), tuple(words)
                )
            words, first, previous_word = [], None, ""
            continue

        if first is None:
            first = token.start()
        if kind == "open":
            parens += 1
        elif kind == "close":
            parens = max(0, parens - 1)
        elif kind == "word":
            word = token.group().lower()
            if len(words) < _KEPT_WORDS:
                words.append(word)
            if parens == 0 and _starts_routine(words):
                if body_depth == 0:
                    if previous_word == "begin" and word == "atomic":
                        body_depth = 1
                elif word in ("begin", "case"):
                    body_depth += 1
                elif word == "end":
                    body_depth -= 1
            previous_word = word
            continue
        previous_word = ""

    if first is not None:
        yield Statement(sql[first:], first, len(sql), tuple(words))


def _starts_routine(words: List[str]) -> bool:
    return any(tuple(words[: len(p)]) == p for p in _ROUTINE_PREFIXES)


def transaction_command(statement: Statement) -> Optional[str]:
    words = statement.words
    if not words:
        return None
    head = words[0]
    if head in ("begin", "commit", "end", "abort"):
        return head.upper()
    if head == "start" and words[1:2] == ("transaction",):
        return "START TRANSACTION"
    if head == "prepare" and words[1:2] == ("transaction",):
        return "PREPARE TRANSACTION"
    if head == "rollback" and "to" not in words[1:3]:
        return "ROLLBACK"
    return None


def _is_plain(statement: Statement, heads: Tuple[str, ...]) -> bool:
    words = statement.words
    if words[:1] == ("start",):
        return "begin" in heads and statement.text.lower().split() == ["start", "transaction"]
    return (
        words[0] in heads
        and words[1:] in ((), ("work",), ("transaction",))
        and len(statement.text.split()) == len(words)
    )


def refuse_nul(sql: str, label: str) -> None:
    """Raise ValueError if SQL follows a NUL character."""
    position = sql.find("\x00")
    if position >= 0 and sql[position:].strip("\x00 \t\r\n"):
        line = sql.count("\n", 0, position) + 1
        raise ValueError(
            f"{label} contains a NUL character in line {line} of its SQL. PostgreSQL "
            "would not receive the text after it. Remove the character."
        )


def transactional_script(sql: str, label: str) -> str:
    """Return the SQL to run inside a transaction that the caller controls.

    Raises ValueError if SQL follows a NUL character, or for transaction commands
    other than one plain BEGIN and COMMIT pair around all other statements.
    """
    refuse_nul(sql, label)
    statements = split_statements(sql)
    if (
        len(statements) >= 2
        and transaction_command(statements[0]) in ("BEGIN", "START TRANSACTION")
        and transaction_command(statements[-1]) in ("COMMIT", "END")
        and _is_plain(statements[0], ("begin",))
        and _is_plain(statements[-1], ("commit", "end"))
    ):
        opening, closing = statements[0], statements[-1]
        statements = statements[1:-1]
        sql = sql[: opening.start] + sql[opening.end + 1 : closing.start]

    for statement in statements:
        command = transaction_command(statement)
        if command:
            raise ValueError(
                f"{label} contains the transaction command {command}. migretti runs the "
                "section in its own transaction. Remove the command, or add "
                "'-- migrate: no-transaction' to run each statement separately."
            )
    return sql
