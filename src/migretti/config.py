"""Configuration from mg.yaml, .env and environment variables."""

import os
import re
import uuid
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

import yaml
from migretti.environment import load_env_file, variables_of_other_projects
from migretti.logging_setup import get_logger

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
_TARGET_KEYS = ("conninfo", "host", "dbname")
_INT64 = range(-(2**63), 2**63)

_warned_overrides: Set[Tuple[str, str]] = set()


class Hook(NamedTuple):
    template: str
    command: str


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

    def bind(self, value: Any) -> Any:
        if isinstance(value, dict):
            return {self.bind(k): self.bind(v) for k, v in value.items()}
        if isinstance(value, list):
            return [self.bind(v) for v in value]
        if isinstance(value, str):
            return self._token.sub(self._lookup, value)
        return value

    def names(self, value: Any) -> List[str]:
        """Return the variables that a value refers to."""
        found = (self._names[token] for token in self._token.findall(str(value)))
        return [name for name in found if name is not None]

    def _lookup(self, match: "re.Match[str]") -> str:
        name = self._names[match.group()]
        if name is None:
            return "${"
        value = os.environ.get(name)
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


def _requested_env(env: Optional[str]) -> Optional[str]:
    name = env or os.getenv("MG_ENV")
    return None if name == "default" else name


def _select_profile(
    file_config: Dict[str, Any], env: Optional[str]
) -> Optional[Dict[str, Any]]:
    envs = file_config.get("envs")
    name = _requested_env(env)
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
    name = _requested_env(env)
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
    name = _requested_env(env) or "default"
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


def _section_references(config: Any, references: _References, *keys: str) -> List[str]:
    """Return the variables that the database section of a profile refers to."""
    section = config.get("database") if isinstance(config, dict) else None
    if not isinstance(section, dict):
        return []
    return references.names([section.get(key) for key in keys or section])


def _names_database(
    source: Dict[str, Any], references: _References, given: Set[str]
) -> bool:
    """True if the given variables, and not only a literal value, name the database."""
    if "MG_DATABASE_URL" in given or {"MG_DB_HOST", "MG_DB_NAME"} <= given:
        return True
    names = _section_references(source, references, *_TARGET_KEYS)
    return bool(names) and given.issuperset(names)


def _refuse_unreadable_file(
    path: str,
    file_config: Dict[str, Any],
    source: Dict[str, Any],
    references: _References,
    given: Set[str],
    env: Optional[str],
) -> None:
    """Stop if a .env file that cannot be read may name the database or the history."""
    if not _names_database(source, references, given):
        raise RuntimeError(
            f"Cannot read {path}, which may name the database of this project. Make the "
            "file readable for this user, or set MG_DATABASE_URL."
        )
    if env or "MG_ENV" in given:
        return
    envs = file_config.get("envs")
    used = set(_section_references(source, references, *_TARGET_KEYS))
    for name, profile in envs.items() if isinstance(envs, dict) else ():
        if not isinstance(profile, dict):
            continue
        names = set(_section_references(profile, references, *_TARGET_KEYS))
        other = names and names != used and names <= given
        if "history_schema" in profile or (other and "MG_DATABASE_URL" not in given):
            raise RuntimeError(
                f"Cannot read {path}, which may select a profile with MG_ENV. The profile "
                f"'{name}' in {CONFIG_FILENAME} has another history or database. Set "
                "MG_ENV or pass --env. The value 'default' selects no profile."
            )


def _refuse_variables_of_other_projects(
    foreign: Dict[str, str],
    here: Set[str],
    file_config: Dict[str, Any],
    source: Dict[str, Any],
    references: _References,
    given: Set[str],
) -> None:
    """Stop if a .env file of another directory decides about the database.

    A directory that names no database uses the variables that are already loaded.
    """
    if "MG_DATABASE_URL" in given:
        return
    used = {"MG_DATABASE_URL", "MG_ENV", "MG_LOCK_ID", *_DB_VARIABLES}
    used.update(_section_references(source, references))
    names = sorted(n for n in foreign if n in used or n.startswith("PG"))
    if not names:
        return
    own = bool(here & {"MG_DATABASE_URL", *_DB_VARIABLES})
    for config in (file_config, source):
        section = config.get("database")
        if isinstance(section, dict) and any(section.get(k) for k in _TARGET_KEYS):
            own = own or all(
                name in here or (name in os.environ and name not in foreign)
                for name in _section_references(config, references)
            )
    origin = ", ".join(sorted({foreign[name] for name in names}))
    if own:
        raise RuntimeError(
            f"{', '.join(names)} was loaded from {origin} in another directory, but this "
            "directory names a database of its own. Run each project in a process of its "
            "own, or remove these variables from os.environ before the call."
        )
    if ("project", os.getcwd()) not in _warned_overrides:
        logger.info(
            f"This directory names no database. {', '.join(names)} from {origin} is used."
        )
        _warned_overrides.add(("project", os.getcwd()))


def _open_config(
    env: Optional[str],
) -> Tuple[Dict[str, Any], _References, Optional[Dict[str, Any]]]:
    unreadable = load_env_file()
    file_config, references = _read_config_file()
    profile = _select_profile(file_config, env)
    source = file_config if profile is None else profile
    foreign, here = variables_of_other_projects()
    given = {name for name in os.environ if name not in foreign and os.environ[name]}
    for path in unreadable:
        _refuse_unreadable_file(path, file_config, source, references, given, env)
    if foreign:
        _refuse_variables_of_other_projects(
            foreign, here, file_config, source, references, given
        )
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

    url = os.getenv("MG_DATABASE_URL")
    if url:
        _warn_override("MG_DATABASE_URL", env)
        database: Dict[str, Any] = {"conninfo": url}
    else:
        source = file_config if profile is None else profile
        if profile is not None:
            _warn_replaced_keys(file_config, profile, env)
        database = references.bind(_section(source, "database"))
        port = database.get("port")
        if isinstance(port, str) and port.isdigit():
            database["port"] = int(port)
        for variable, key in _DB_VARIABLES.items():
            value = os.getenv(variable)
            if value:
                _warn_override(variable, env)
                database[key] = value

    config: Dict[str, Any] = {"database": database}
    for key, parse in (
        ("lock_id", _parse_lock_id),
        ("history_schema", _parse_history_schema),
    ):
        for scope in (profile or {}, file_config):
            if key in scope:
                config[key] = parse(
                    references.bind(scope[key]), f"'{key}' in {CONFIG_FILENAME}"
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
        result[name] = Hook(references.template(command), references.bind(command))
    return result
