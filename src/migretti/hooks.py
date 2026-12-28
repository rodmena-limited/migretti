import subprocess
from typing import Dict, Optional

from migretti.config import Hook, load_hooks
from migretti.logging_setup import get_logger

logger = get_logger()


def execute_hook(hook_name: str, env: Optional[str] = None) -> None:
    """Run the hook of a profile, if it is configured."""
    run_hook(hook_name, load_hooks(env=env))


def run_hook(hook_name: str, hooks: Dict[str, Hook]) -> None:
    """Run the hook through the shell. Raises RuntimeError if it fails."""
    hook = hooks.get(hook_name)
    if hook is None:
        return

    logger.info(f"Running {hook_name} hook: {hook.template}")
    result = subprocess.run(
        hook.command,
        shell=True,
        check=False,
        text=True,
        capture_output=True,
    )
    if result.stdout.strip():
        logger.info(f"Hook output: {result.stdout.strip()}")
    if result.returncode != 0:
        if result.stderr.strip():
            logger.error(f"Hook error output: {result.stderr.strip()}")
        raise RuntimeError(f"Hook {hook_name} failed with status {result.returncode}")
