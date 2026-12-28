"""Configuration from mg.yaml, .env and environment variables."""

import os
import re
import uuid
from typing import Any, Dict, List, NamedTuple, Optional, Set, Tuple

import yaml
from dotenv import dotenv_values, load_dotenv

from migretti.logging_setup import get_logger

logger = get_logger()

CONFIG_FILENAME = "mg.yaml"
_PACKAGE_DIRECTORIES = ("site-packages", "dist-packages")
HOOK_NAMES = ("pre_apply", "post_apply", "pre_rollback", "post_rollback")

_REFERENCE = re.compile(r"\$\$\{|\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
_DB_VARIABLES = {
    "MG_DB_HOST": "host",
    "MG_DB_PORT": "port",
    "MG_DB_USER": "user",
    "MG_DB_PASSWORD": "password",
    "MG_DB_NAME": "dbname",
}
_INT64 = range(-(2**63), 2**63)

_warned_overrides: Set[Tuple[str, str]] = set()
_warned_env_files: Set[str] = set()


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


def _env_files(start: str, within_project: bool) -> List[str]:
    found: List[str] = []
    directory = os.path.abspath(start)
    while True:
        if within_project and os.path.basename(directory) in _PACKAGE_DIRECTORIES:
            return found
        path = os.path.join(directory, ".env")
        if os.path.isfile(path):
            found.append(path)
        parent = os.path.dirname(directory)
        at_repository = os.path.exists(os.path.join(directory, ".git"))
        if parent == directory or (within_project and at_repository):
            return found
        directory = parent


def load_env_file() -> List[str]:
    """Load the .env files from the current directory up to the repository root.

    The search does not leave a site-packages or dist-packages directory.
    Variables that are set already win, then the nearest file.
    Returns the files that cannot be read and could have set MG_DATABASE_URL.
    """
    paths = _env_files(os.getcwd(), within_project=True)
    in_doubt = []
    for path in paths:
        try:
            load_dotenv(path)
        except (OSError, ValueError) as e:
            if path not in _warned_env_files:
                text = "it is not UTF-8 text"
                reason = (
                    (e.strerror or type(e).__name__) if isinstance(e, OSError) else text
                )
                logger.warning(
                    f"Cannot read {path}: {reason}. Its variables are not used."
                )
                _warned_env_files.add(path)
            if not os.getenv("MG_DATABASE_URL"):
                in_doubt.append(path)
                break

    package_dir = os.path.dirname(os.path.abspath(__file__))
    for path in _env_files(package_dir, within_project=False)[:1]:
        if path in paths or path in _warned_env_files:
            continue
        try:
            values = dotenv_values(path)
        except (OSError, ValueError):
            continue
        names = sorted(n for n in values if n.startswith("MG_") and n not in os.environ)
        if names:
            logger.warning(
                f"{path} sets {', '.join(names)}, but migretti does not read it: it is "
                "outside the current project. Releases before 0.11.0 read it."
            )
            _warned_env_files.add(path)
    return in_doubt


def _load_environment() -> None:
    in_doubt = load_env_file()
    if in_doubt:
        raise RuntimeError(
            f"Cannot read {', '.join(in_doubt)}, which may name the database of this "
            "project. Make the file readable for this user, or set MG_DATABASE_URL."
        )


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
    name = _requested_env(env) or "default"
    if not isinstance(section, dict) or ("database", name) in _warned_overrides:
        return
    present = {*section, "conninfo"}
    present.update(
        key for variable, key in _DB_VARIABLES.items() if os.getenv(variable)
    )
    lost = [str(key) for key in _section(file_config, "database") if key not in present]
    if lost and "conninfo" not in section:
        logger.warning(
            f"envs.{name}.database replaces the top-level 'database' section of "
            f"{CONFIG_FILENAME}. These keys are not used: {', '.join(sorted(lost))}."
        )
        _warned_overrides.add(("database", name))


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
    _load_environment()
    file_config, references = _read_config_file()
    profile = _select_profile(file_config, env)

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
    _load_environment()
    file_config, references = _read_config_file()
    profile = _select_profile(file_config, env) or {}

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
