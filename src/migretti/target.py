"""Checks that the .env files leave no doubt about the target of a command."""

import logging
import os
import re
from typing import Any, Dict, Mapping, NamedTuple, Optional, Set, Tuple

from migretti.config_file import (
    CONFIG_FILENAME,
    References,
    database_section,
    database_settings,
    select_profile,
)
from migretti.environment import SWITCH, environment_without, loaded_elsewhere
from migretti.logging_setup import get_logger
from migretti.safety import is_production

logger = get_logger()

_NAMING_KEYS = ("conninfo", "service", "host", "hostaddr", "dbname")
_LIBPQ_VARIABLES = {
    "service": "PGSERVICE",
    "servicefile": "PGSERVICEFILE",
    "host": "PGHOST",
    "hostaddr": "PGHOSTADDR",
    "port": "PGPORT",
    "dbname": "PGDATABASE",
    "user": "PGUSER",
    "options": "PGOPTIONS",
}
_OPTIONS_OF_TARGET = re.compile(r"search_path|role", re.IGNORECASE)

_reported: Set[Tuple[str, str]] = set()


class Project(NamedTuple):
    file_config: Dict[str, Any]
    references: References
    env: Optional[str]
    with_hooks: bool

    def scope(self, environ: Mapping[str, str]) -> Dict[str, Any]:
        """Return the settings that apply with these variables."""
        profile = select_profile(self.file_config, self.env, environ)
        if profile is None:
            return self.file_config
        scope = {**self.file_config, **profile}
        scope["database"] = profile.get("database")
        hooks = (self.file_config.get("hooks"), profile.get("hooks"))
        scope["hooks"] = {
            name: command
            for section in hooks
            if isinstance(section, dict)
            for name, command in section.items()
        }
        return scope


class Target(NamedTuple):
    connection: Dict[str, str]
    history_schema: str
    hooks: Tuple[Tuple[str, str, str], ...]
    production: bool
    lock_id: str


def _connection(database: Dict[str, Any], environ: Mapping[str, str]) -> Dict[str, str]:
    """Return the settings that decide which database and role libpq uses."""
    import psycopg
    from psycopg.conninfo import conninfo_to_dict

    if not database:
        return {}
    conninfo = str(database.get("conninfo") or "")
    values: Mapping[str, Any] = database
    if conninfo:
        try:
            values = conninfo_to_dict(conninfo)
        except psycopg.Error:
            return {"conninfo": conninfo}
    result = {}
    for key, variable in _LIBPQ_VARIABLES.items():
        value = values.get(key) or environ.get(variable)
        if value:
            result[key] = str(value)
    if not _OPTIONS_OF_TARGET.search(result.get("options", "")):
        result.pop("options", None)
    return result


def _names_database(database: Dict[str, Any], environ: Mapping[str, str]) -> bool:
    connection = _connection(database, environ)
    return any(connection.get(key) for key in _NAMING_KEYS)


def _hook(
    project: Project, name: Any, command: Any, values: Mapping[str, str]
) -> Tuple[str, str, str]:
    """Return the name of a hook, its command and the values of its variables."""
    text = str(command)
    variables = [values.get(variable) for variable in project.references.names(text)]
    return str(name), project.references.template(text), str(variables)


def _target(
    project: Project,
    environ: Mapping[str, str],
    values: Optional[Mapping[str, str]] = None,
) -> Target:
    """Return where a command works with these variables.

    References in mg.yaml use the values. Their default is environ.
    """
    known = environ if values is None else values
    scope = project.scope(environ)
    bind = project.references.bind
    connection = _connection(
        database_settings(scope, project.references, environ, known), environ
    )
    if connection and "service" not in connection:
        connection.setdefault("port", "5432")
        if "user" in connection:
            connection.setdefault("dbname", connection["user"])
    hooks = scope.get("hooks") if project.with_hooks else None
    commands = hooks.items() if isinstance(hooks, dict) else ()
    return Target(
        connection,
        str(bind(scope.get("history_schema") or "", known)),
        tuple(sorted(_hook(project, name, text, known) for name, text in commands if text)),
        is_production(project.env or environ.get("MG_ENV")),
        environ.get("MG_LOCK_ID") or str(bind(scope.get("lock_id") or "", known)),
    )


def _own_target(project: Project, elsewhere: Mapping[str, str]) -> Tuple[Target, bool]:
    """Return where a command would work in a new process.

    The second result is False if the project names no database. The first one then
    contains the loaded variables that the project does not set itself.
    Raises RuntimeError if a new process cannot use the database of the project.
    """
    environ = environment_without(elsewhere)
    scope = project.scope(environ)
    names = project.references.names
    section = database_section(scope)
    missing = set(names([scope.get(key) for key in ("history_schema", "lock_id", "hooks")]))
    missing.update(names(section))
    missing.difference_update(environ)
    known = {k: v for k, v in section.items() if missing.isdisjoint(names(v))}
    settings = database_settings({"database": known}, project.references, environ)
    if _names_database(settings, environ):
        filled = {name: os.environ[name] for name in missing if name in elsewhere}
        return _target(project, environ, {**environ, **filled}), True
    both = [name for name in elsewhere if name in environ or name == SWITCH]
    return _target(project, environment_without(both)), False


def _report(level: int, text: str) -> None:
    key = (os.getcwd(), text)
    if key not in _reported:
        _reported.add(key)
        logger.log(level, text)


def refuse_variables_of_other_projects(project: Project) -> None:
    """Stop if this project would work in another place in a process of its own.

    A directory that names no database uses the variables that are already loaded.
    """
    elsewhere = loaded_elsewhere()
    if not elsewhere:
        return
    try:
        used = _target(project, os.environ)
    except RuntimeError:
        return
    files = ", ".join(sorted(set(elsewhere.values())))
    try:
        own, named = _own_target(project, elsewhere)
        stop = (
            (named and own.connection != used.connection)
            or own[1:3] != used[1:3]
            or (own.production and not used.production)
        )
    except RuntimeError:
        stop = True
    if not stop:
        if not named:
            _report(
                logging.INFO,
                f"This directory names no database. Variables from {files} are used.",
            )
        if own.lock_id != used.lock_id:
            _report(
                logging.WARNING,
                f"Variables from {files} change the lock id of this project. A runner that "
                "starts in this directory uses another one and does not wait for this run.",
            )
        return

    causes = []
    for name in sorted(elsewhere):
        try:
            changed = _target(project, environment_without([name]))[:4] != used[:4]
        except RuntimeError:
            changed = True
        if changed:
            causes.append(name)
    causes = causes or sorted(elsewhere)
    files = ", ".join(sorted({elsewhere[name] for name in causes}))
    raise RuntimeError(
        f"{', '.join(causes)} was loaded from {files} in another directory. In a process "
        "of its own, this project would use another database, role, history, production "
        "profile or hook. Run each project in a process of its own, or remove these "
        "variables from os.environ before the call."
    )


def refuse_unreadable_file(path: str, project: Project) -> None:
    """Stop if a .env file that cannot be read may name the database or the history."""
    environ: Mapping[str, str] = os.environ
    elsewhere = loaded_elsewhere()
    if elsewhere:
        environ = environment_without(elsewhere)
    given = {name for name, value in environ.items() if value}
    references = project.references
    section = database_section(project.scope(environ))
    names = references.names({key: section.get(key) for key in _NAMING_KEYS})
    by_url = "MG_DATABASE_URL" in given
    by_parts = {"MG_DB_HOST", "MG_DB_NAME"} <= given
    if not (
        by_url
        or (by_parts and not section.get("conninfo"))
        or (names and given.issuperset(names))
    ):
        raise RuntimeError(
            f"Cannot read {path}, which may name the database of this project. Make the "
            "file readable for this user, or set MG_DATABASE_URL."
        )
    if project.env or "MG_ENV" in given:
        return

    def compared(scope: Dict[str, Any]) -> Tuple[str, str]:
        own = database_section(scope)
        if by_url or (by_parts and not own.get("conninfo")) or not own:
            own = section
        parts = [own.get(key) for key in (*_NAMING_KEYS, "port")]
        schema = scope.get("history_schema") or ""
        return references.template(str(parts)), references.template(str(schema))

    current = compared(project.scope(environ))
    envs = project.file_config.get("envs")
    for name, profile in envs.items() if isinstance(envs, dict) else ():
        if isinstance(profile, dict):
            other = {**project.file_config, "database": None, **profile}
            if compared(other) != current:
                raise RuntimeError(
                    f"Cannot read {path}, which may select a profile with MG_ENV. The "
                    f"profile '{name}' in {CONFIG_FILENAME} has another history or "
                    "database. Set MG_ENV or pass --env. The value 'default' selects no "
                    "profile."
                )
