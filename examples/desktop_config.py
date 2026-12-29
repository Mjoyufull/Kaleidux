"""Read opt-in desktop morph settings from Kaleidux's config."""

import os
from pathlib import Path
import tomllib


def default_path():
    root = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    return root / "kaleidux" / "config.toml"


def load(path=None):
    file = Path(path).expanduser() if path else default_path()
    if path is None and not file.is_file():
        return {}
    with file.open("rb") as stream:
        config = tomllib.load(stream)
    return table(config, "global")


def table(config, name):
    value = config.get(name, {})
    if not isinstance(value, dict):
        raise ValueError(f"{name} must be a TOML table")
    return value


def settings(argv, section):
    for index, arg in enumerate(argv):
        if arg == "--config" and index + 1 < len(argv):
            return table(load(argv[index + 1]), section)
        if arg.startswith("--config="):
            return table(load(arg.partition("=")[2]), section)
    return table(load(), section)
