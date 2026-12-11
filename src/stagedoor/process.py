import fcntl
import logging
import os
import sys
from collections.abc import Mapping
from pathlib import Path

from stagedoor.config import Config, ConfigError, load_config
from stagedoor.paths import default_config_path

EXIT_FAILED = 1
EXIT_USAGE = 2


def say(message: str) -> None:
    print(f"stagedoor: {message}", file=sys.stderr)


def load_config_or_report(config_path: Path | None, env: Mapping[str, str]) -> Config | None:
    try:
        return load_config(config_path or default_config_path(env), env)
    except ConfigError as exc:
        say(str(exc))
        return None


def configure_logging() -> None:
    logging.basicConfig(
        level=logging.INFO,
        stream=sys.stderr,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    for name in ("httpx", "httpcore"):
        logging.getLogger(name).setLevel(logging.WARNING)


def acquire_lock(path: Path) -> int | None:
    fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        os.close(fd)
        return None
    return fd


def release_lock(fd: int) -> None:
    fcntl.flock(fd, fcntl.LOCK_UN)
    os.close(fd)
