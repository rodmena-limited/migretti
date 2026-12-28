"""Configuration from mg.yaml, .env and environment variables."""

import os
import re
from typing import Any, Dict, NamedTuple, Optional, Set, Tuple

from migretti.config_file import (
    CONFIG_FILENAME,
    DB_VARIABLES,
    References,
    database_settings,
    read_config_file,
    requested_env,
    section,
    select_profile,
)
from migretti.environment import load_env_file
from migretti.logging_setup import get_logger
from migretti.target import (
    Project,
    refuse_unreadable_file,
    refuse_variables_of_other_projects,
)

logger = get_logger()

HOOK_NAMES = ("pre_apply", "post_apply", "pre_rollback", "post_rollback")

_INT64 = range(-(2**63), 2**63)

_warned_overrides: Set[Tuple[str, str]] = set()


class Hook(NamedTuple):
    template: str
    command: str


def _warn_override(variable: str, env: Optional[str]) -> None:
    name = requested_env(env, os.environ)
    if name and (variable, name) not in _warned_overrides:
        logger.warning(
            f"{variable} is set and overrides the '{name}' environment profile."
        )
        _warned_overrides.add((variable, name))


def _warn_replaced_keys(
    file_config: Dict[str, Any], profile: Dict[str, Any], env: Optional[str]
) -> None:
    own = profile.get("database")
    replaced = file_config.get("database")
    name = requested_env(env, os.environ) or "default"
    if not isinstance(own, dict) or not isinstance(replaced, dict):
        return
    if ("database", name) in _warned_overrides:
        return
    present = {*own, "conninfo"}
    present.update(
        key for variable, key in DB_VARIABLES.items() if os.getenv(variable)
    )
    lost = [str(key) for key in replaced if key not in present]
    if lost and "conninfo" not in own:
        logger.warning(
            f"envs.{name}.database replaces the top-level 'database' section of "
            f"{CONFIG_FILENAME}. These keys are not used: {', '.join(sorted(lost))}."
        )
        _warned_overrides.add(("database", name))


def _open_config(
    env: Optional[str], with_hooks: bool = False
) -> Tuple[Dict[str, Any], References, Optional[Dict[str, Any]]]:
    unreadable = load_env_file()
    file_config, references = read_config_file()
    profile = select_profile(file_config, env, os.environ)
    project = Project(file_config, references, env, with_hooks)
    for path in unreadable:
        refuse_unreadable_file(path, project)
    refuse_variables_of_other_projects(project)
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
        overriding = tuple(DB_VARIABLES)
        if profile is not None:
            _warn_replaced_keys(file_config, profile, env)
    source = file_config if profile is None else profile
    database = database_settings(source, references, os.environ)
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
    file_config, references, selected = _open_config(env, with_hooks=True)
    profile = selected or {}

    hooks = {**section(file_config, "hooks"), **section(profile, "hooks")}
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
