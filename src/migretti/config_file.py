"""The file mg.yaml, its profiles and its ${VAR} references."""

import os
import re
import uuid
from typing import Any, Dict, List, Mapping, Optional, Tuple

import yaml

CONFIG_FILENAME = "mg.yaml"
DB_VARIABLES = {
    "MG_DB_HOST": "host",
    "MG_DB_PORT": "port",
    "MG_DB_USER": "user",
    "MG_DB_PASSWORD": "password",
    "MG_DB_NAME": "dbname",
}

_REFERENCE = re.compile(r"\$\$\{|\$\{([A-Za-z_][A-Za-z0-9_]*)\}")


class References:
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


def read_config_file() -> Tuple[Dict[str, Any], References]:
    references = References()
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


def requested_env(env: Optional[str], environ: Mapping[str, str]) -> Optional[str]:
    name = env or environ.get("MG_ENV")
    return None if name == "default" else name


def select_profile(
    file_config: Dict[str, Any], env: Optional[str], environ: Mapping[str, str]
) -> Optional[Dict[str, Any]]:
    envs = file_config.get("envs")
    name = requested_env(env, environ)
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


def section(source: Dict[str, Any], key: str) -> Dict[str, Any]:
    value = source.get(key)
    if value is None:
        return {}
    if not isinstance(value, dict):
        raise RuntimeError(f"'{key}' in {CONFIG_FILENAME} must be a mapping.")
    return value


def database_section(source: Dict[str, Any]) -> Dict[str, Any]:
    """Return the database section, or an empty one if it is not a mapping."""
    value = source.get("database")
    return value if isinstance(value, dict) else {}


def database_settings(
    source: Dict[str, Any],
    references: References,
    environ: Mapping[str, str],
    values: Optional[Mapping[str, str]] = None,
) -> Dict[str, Any]:
    """Return the connection settings. The variables of migretti replace the section.

    References in the section use the values. Their default is environ.
    """
    url = environ.get("MG_DATABASE_URL")
    if url:
        return {"conninfo": url}
    known = environ if values is None else values
    database: Dict[str, Any] = references.bind(section(source, "database"), known)
    port = database.get("port")
    if isinstance(port, str) and port.isdigit():
        database["port"] = int(port)
    for variable, key in DB_VARIABLES.items():
        value = environ.get(variable)
        if value:
            database[key] = value
    return database
