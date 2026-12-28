"""Configuration from mg.yaml, .env and environment variables."""

import os
import re
import uuid
from typing import Any, Dict, List, Mapping, NamedTuple, Optional, Set, Tuple

import psycopg
import yaml
from psycopg.conninfo import conninfo_to_dict

from migretti.environment import environment_without, load_env_file, loaded_elsewhere
from migretti.logging_setup import get_logger
from migretti.safety import is_production

logger = get_logger()

CONFIG_FILENAME = "mg.yaml"
HOOK_NAMES = ("pre_apply", "post_apply", "pre_rollback", "post_rollback")

_REFERENCE = re.compile(r"\$\$\{|\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_DB_VARIABLES = {
    "MG_DB_HOST": "host",
    "MG_DB_PORT": "port",
    "MG_DB_USER": "user",
    "MG_DB_PASSWORD": "password",
    "MG_DB_NAME": "dbname",
}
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
_INT64 = range(-(2**63), 2**63)

_warned_overrides: Set[Tuple[str, str]] = set()


class Hook(NamedTuple):
    template: str
    command: str


class _Target(NamedTuple):
    connection: Dict[str, str]
    history_schema: str
    production: bool
    lock_id: str


class _References:
    """Stands in for ${VAR} while YAML is parsed and binds the values afterwards."""

    def __init__(self) -> None:
        self._key = f"mg{uuid.uuid4().hex}x"
        self._names: Dict[str, Optional[str]] = {}
        self._token = re.compile(self._key + r"\d+z")

    def hide(self, text: str) -> str:
        def replace(match: "re.Match[str]") -> str:
            token = f"{self._key}{len(self._names)}z"
            self._names[token] = match.group(1)
            return token

        return _REFERENCE.sub(replace, text)

    def template(self, value: str) -> str:
        def restore(match: "re.Match[str]") -> str:
            name = self._names[match.group()]
            return "$${" if name is None else "${" + name + "}"

        return self._token.sub(restore, value)

    def bind(self, value: Any, environ: Mapping[str, str]) -> Any:
        if isinstance(value, dict):
            return {
                self.bind(k, environ): self.bind(v, environ) for k, v in value.items()
            }
        if isinstance(value, list):
            return [self.bind(v, environ) for v in value]
        if isinstance(value, str):
            return self._token.sub(lambda match: self._lookup(match, environ), value)
        return value

    def names(self, value: Any) -> List[str]:
        """Return the variables that a value refers to."""
        found = (self._names[token] for token in self._token.findall(str(value)))
        return [name for name in found if name is not None]

    def _lookup(self, match: "re.Match[str]", environ: Mapping[str, str]) -> str:
        name = self._names[match.group()]
        if name is None:
            return "${"
        value = environ.get(name)
        if value is None:
            raise RuntimeError(
                f"Environment variable '{name}' referenced in {CONFIG_FILENAME} is not set."
            )
        return value


def _read_config_file() -> Tuple[Dict[str, Any], _References]:
    references = _References()
    if not os.path.exists(CONFIG_FILENAME):
        return {}, references
    try:
        with open(CONFIG_FILENAME, "r", encoding="utf-8") as f:
            parsed = yaml.safe_load(references.hide(f.read()))
    except yaml.MarkedYAMLError as e:
        mark = e.problem_mark or e.context_mark
        where = f" in line {mark.line + 1}, column {mark.column + 1}" if mark else ""
        raise RuntimeError(
            f"{CONFIG_FILENAME} is not valid YAML{where}. Quote values that contain "
            "special characters."
        ) from None
    except (yaml.YAMLError, OSError, UnicodeDecodeError) as e:
        raise RuntimeError(
            f"Cannot read {CONFIG_FILENAME}: {type(e).__name__}"
        ) from None
    if parsed is None:
        return {}, references
    if not isinstance(parsed, dict):
        raise RuntimeError(f"{CONFIG_FILENAME} must contain a mapping at the top level.")
    return parsed, references


def _requested_env(env: Optional[str], environ: Mapping[str, str]) -> Optional[str]:
    name = env or environ.get("MG_ENV")
    return None if name == "default" else name


def _select_profile(
    file_config: Dict[str, Any], env: Optional[str], environ: Mapping[str, str]
) -> Optional[Dict[str, Any]]:
    envs = file_config.get("envs")
    name = _requested_env(env, environ)
    if name is None:
        default = envs.get("default") if isinstance(envs, dict) else None
        return default if isinstance(default, dict) else None

    if not isinstance(envs, dict) or name not in envs:
        available = sorted(str(e) for e in envs) if isinstance(envs, dict) else []
        detail = (
            f" (available: {', '.join(available)})"
            if available
            else f" (no 'envs' section in {CONFIG_FILENAME})"
        )
        raise RuntimeError(
            f"Environment '{name}' is not defined in {CONFIG_FILENAME}{detail}."
        )
    if not isinstance(envs[name], dict):
        raise RuntimeError(
            f"Environment '{name}' in {CONFIG_FILENAME} is not a mapping."
        )
    profile: Dict[str, Any] = envs[name]
    return profile


def _section(source: Dict[str, Any], key: str) -> Dict[str, Any]:
    value = source.get(key)
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise RuntimeError(f"'{key}' in {CONFIG_FILENAME} must be a mapping.")
    return value


def _warn_override(variable: str, env: Optional[str]) -> None:
    name = _requested_env(env, os.environ)
    if name and (variable, name) not in _warned_overrides:
        logger.warning(
            f"{variable} is set and overrides the '{name}' environment profile."
        )
        _warned_overrides.add((variable, name))


def _warn_replaced_keys(
    file_config: Dict[str, Any], profile: Dict[str, Any], env: Optional[str]
) -> None:
    section = profile.get("database")
    replaced = file_config.get("database")
    name = _requested_env(env, os.environ) or "default"
    if not isinstance(section, dict) or not isinstance(replaced, dict):
        return
    if ("database", name) in _warned_overrides:
        return
    present = {*section, "conninfo"}
    present.update(
        key for variable, key in _DB_VARIABLES.items() if os.getenv(variable)
    )
    lost = [str(key) for key in replaced if key not in present]
    if lost and "conninfo" not in section:
        logger.warning(
            f"envs.{name}.database replaces the top-level 'database' section of "
            f"{CONFIG_FILENAME}. These keys are not used: {', '.join(sorted(lost))}."
        )
        _warned_overrides.add(("database", name))


def _database_section(source: Dict[str, Any]) -> Dict[str, Any]:
    section = source.get("database")
    return section if isinstance(section, dict) else {}


def _database(
    source: Dict[str, Any], references: _References, environ: Mapping[str, str]
) -> Dict[str, Any]:
    """Return the connection settings. The variables of migretti replace the section."""
    url = environ.get("MG_DATABASE_URL")
    if url:
        return {"conninfo": url}
    database: Dict[str, Any] = references.bind(_section(source, "database"), environ)
    port = database.get("port")
    if isinstance(port, str) and port.isdigit():
        database["port"] = int(port)
    for variable, key in _DB_VARIABLES.items():
        value = environ.get(variable)
        if value:
            database[key] = value
    return database


def _connection(database: Dict[str, Any], environ: Mapping[str, str]) -> Dict[str, str]:
    """Return the settings that decide which database and role libpq uses."""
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
    return result


def _names_database(database: Dict[str, Any], environ: Mapping[str, str]) -> bool:
    connection = _connection(database, environ) if database else {}
    return any(connection.get(key) for key in _NAMING_KEYS)


def _target(
    file_config: Dict[str, Any],
    references: _References,
    env: Optional[str],
    environ: Mapping[str, str],
) -> _Target:
    """Return where a command works with these variables."""
    profile = _select_profile(file_config, env, environ)
    source = file_config if profile is None else profile
    database = _database(source, references, environ)
    scope = {**file_config, **source}
    return _Target(
        _connection(database, environ) if database else {},
        str(references.bind(scope.get("history_schema") or "", environ)),
        is_production(env or environ.get("MG_ENV")),
        environ.get("MG_LOCK_ID")
        or str(references.bind(scope.get("lock_id") or "", environ)),
    )


def _own_target(
    file_config: Dict[str, Any],
    references: _References,
    env: Optional[str],
    elsewhere: Mapping[str, str],
) -> Optional[_Target]:
    """Return where a command would work in a new process, or None without a database.

    Raises RuntimeError if the project names a database that a new process cannot use.
    """
    environ = environment_without(elsewhere)
    profile = _select_profile(file_config, env, environ)
    section = _database_section(file_config if profile is None else profile)
    missing = {name for name in references.names(section) if name not in environ}
    known = {
        key: value
        for key, value in section.items()
        if missing.isdisjoint(references.names(value))
    }
    if not _names_database(_database({"database": known}, references, environ), environ):
        return None
    environ.update({n: os.environ[n] for n in missing if n in elsewhere})
    return _target(file_config, references, env, environ)


def _report_shared_variables(
    own: Optional[_Target], used: _Target, elsewhere: Mapping[str, str]
) -> None:
    key = ("project", os.getcwd())
    if key in _warned_overrides:
        return
    files = ", ".join(sorted(set(elsewhere.values())))
    if own is None:
        logger.info(f"This directory names no database. Variables from {files} are used.")
        _warned_overrides.add(key)
    elif own.lock_id != used.lock_id:
        logger.warning(
            f"Variables from {files} change the lock id of this project. A runner that "
            "starts in this directory uses another one and does not wait for this run."
        )
        _warned_overrides.add(key)


def _refuse_variables_of_other_projects(
    file_config: Dict[str, Any],
    references: _References,
    env: Optional[str],
    elsewhere: Mapping[str, str],
) -> None:
    """Stop if this project would work in another place in a process of its own.

    A directory that names no database uses the variables that are already loaded.
    """
    try:
        used = _target(file_config, references, env, os.environ)
    except RuntimeError:
        return
    own: Optional[_Target] = None
    try:
        own = _own_target(file_config, references, env, elsewhere)
        stop = own is not None and (
            own[:2] != used[:2] or (own.production and not used.production)
        )
    except RuntimeError:
        stop = True
    if not stop:
        _report_shared_variables(own, used, elsewhere)
        return

    names = []
    for name in sorted(elsewhere):
        try:
            other = _target(file_config, references, env, environment_without([name]))
            changed = other[:3] != used[:3]
        except RuntimeError:
            changed = True
        if changed:
            names.append(name)
    names = names or sorted(elsewhere)
    files = ", ".join(sorted({elsewhere[name] for name in names}))
    raise RuntimeError(
        f"{', '.join(names)} was loaded from {files} in another directory, but this "
        "directory names a database of its own. Run each project in a process of its "
        "own, or remove these variables from os.environ before the call."
    )


def _refuse_unreadable_file(
    path: str,
    file_config: Dict[str, Any],
    references: _References,
    env: Optional[str],
    environ: Mapping[str, str],
) -> None:
    """Stop if a .env file that cannot be read may name the database or the history."""
    given = {name for name, value in environ.items() if value}
    profile = _select_profile(file_config, env, environ)
    section = _database_section(file_config if profile is None else profile)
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
    if env or "MG_ENV" in given:
        return

    def compared(source: Dict[str, Any]) -> Tuple[str, str]:
        own = _database_section(source)
        if by_url or (by_parts and not own.get("conninfo")) or not own:
            own = section
        parts = [own.get(key) for key in (*_NAMING_KEYS, "port")]
        schema = {**file_config, **source}.get("history_schema") or ""
        return references.template(str(parts)), references.template(str(schema))

    envs = file_config.get("envs")
    current = compared(profile or {})
    for name, other in envs.items() if isinstance(envs, dict) else ():
        if isinstance(other, dict) and compared(other) != current:
            raise RuntimeError(
                f"Cannot read {path}, which may select a profile with MG_ENV. The profile "
                f"'{name}' in {CONFIG_FILENAME} has another history or database. Set "
                "MG_ENV or pass --env. The value 'default' selects no profile."
            )


def _open_config(
    env: Optional[str],
) -> Tuple[Dict[str, Any], _References, Optional[Dict[str, Any]]]:
    unreadable = load_env_file()
    file_config, references = _read_config_file()
    profile = _select_profile(file_config, env, os.environ)
    elsewhere = loaded_elsewhere()
    if unreadable:
        environ = environment_without(elsewhere) if elsewhere else os.environ
        _refuse_unreadable_file(unreadable[0], file_config, references, env, environ)
    if elsewhere:
        _refuse_variables_of_other_projects(file_config, references, env, elsewhere)
    return file_config, references, profile


def _parse_lock_id(value: Any, source: str) -> int:
    if isinstance(value, str) and re.fullmatch(r"\s*[+-]?[0-9]+\s*", value):
        value = int(value)
    if isinstance(value, bool) or not isinstance(value, int) or value not in _INT64:
        raise RuntimeError(
            f"{source} must be an integer that fits into 64 bits, got {value!r}. "
            "All runners of one database must use the same lock id."
        )
    return value


def _parse_history_schema(value: Any, source: str) -> str:
    if not isinstance(value, str) or not value or "\x00" in value:
        raise RuntimeError(f"{source} must be the name of a schema, got {value!r}.")
    return value


def load_config(env: Optional[str] = None) -> Dict[str, Any]:
    """Return the settings of one profile.

    Precedence: environment variables, then the profile, then the root of mg.yaml.
    Raises RuntimeError if --env or MG_ENV names a profile that does not exist.
    """
    file_config, references, profile = _open_config(env)

    overriding: Tuple[str, ...] = ("MG_DATABASE_URL",)
    if not os.getenv("MG_DATABASE_URL"):
        overriding = tuple(_DB_VARIABLES)
        if profile is not None:
            _warn_replaced_keys(file_config, profile, env)
    source = file_config if profile is None else profile
    database = _database(source, references, os.environ)
    for variable in overriding:
        if os.getenv(variable):
            _warn_override(variable, env)

    config: Dict[str, Any] = {"database": database}
    for key, parse in (
        ("lock_id", _parse_lock_id),
        ("history_schema", _parse_history_schema),
    ):
        for scope in (profile or {}, file_config):
            if key in scope:
                config[key] = parse(
                    references.bind(scope[key], os.environ), f"'{key}' in {CONFIG_FILENAME}"
                )
                break
    lock_id = os.getenv("MG_LOCK_ID")
    if lock_id:
        config["lock_id"] = _parse_lock_id(lock_id, "MG_LOCK_ID")
    return config


def load_hooks(env: Optional[str] = None) -> Dict[str, Hook]:
    """Return the hooks of one profile, by name. Profile hooks replace root hooks."""
    file_config, references, selected = _open_config(env)
    profile = selected or {}

    hooks = {**_section(file_config, "hooks"), **_section(profile, "hooks")}
    result = {}
    for name, command in hooks.items():
        if name not in HOOK_NAMES:
            raise RuntimeError(
                f"Unknown hook '{name}' in {CONFIG_FILENAME}. Supported hooks: "
                f"{', '.join(HOOK_NAMES)}."
            )
        if command is None or command == "":
            continue
        if not isinstance(command, str):
            raise RuntimeError(
                f"Hook '{name}' in {CONFIG_FILENAME} must be one shell command as a string."
            )
        result[name] = Hook(
            references.template(command), references.bind(command, os.environ)
        )
    return result
