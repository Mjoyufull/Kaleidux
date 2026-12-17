#!/usr/bin/env python3
"""Start the widget recipes, media player and weather morphs enabled in Kaleidux config."""

import argparse
from pathlib import Path
import signal
import subprocess
import sys
import time

from desktop_config import default_path, load, table
from morph_ipc import client_binary


def widget_command(recipe, config_dir):
    if not isinstance(recipe, dict):
        raise ValueError("Use [[global.morphs]] for each widget recipe")
    path = Path(recipe["recipe"]).expanduser()
    if not path.is_absolute():
        path = config_dir / path
    command = [client_binary(), "widget", str(path)]
    if output := recipe.get("output"):
        command.extend(("--output", output))
    for name, value in table(recipe, "variables").items():
        command.extend(("--var", f"{name}={value}"))
    return command


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=default_path())
    args = parser.parse_args()
    config = args.config.expanduser().resolve()
    directory = Path(__file__).resolve().parent
    cleanup, providers = [], []
    try:
        settings = load(config)
        for recipe in settings.get("morphs", []):
            command = widget_command(recipe, config.parent)
            subprocess.run(command, check=True, timeout=9)
            cleanup.append([*command, "--clear"])
        for section in ("player", "weather"):
            provider = table(settings, section)
            enabled = provider.get("enable", False)
            if not isinstance(enabled, bool):
                raise ValueError(f"global.{section}.enable must be true or false")
            if not enabled:
                continue
            command = [
                sys.executable, str(directory / f"{section}-morph.py"), "--config", str(config),
            ]
            if section == "weather" and provider.get("condition") is not None:
                subprocess.run(command, check=True, timeout=15)
                cleanup.append([*command, "clear"])
            else:
                providers.append(subprocess.Popen(command))
        while cleanup or providers:
            if any(provider.poll() is not None for provider in providers):
                return max(provider.poll() or 0 for provider in providers)
            time.sleep(.25)
        return 0
    except KeyboardInterrupt:
        return 0
    except (OSError, KeyError, TypeError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"desktop-morphs: {error}\n")
    finally:
        for provider in providers:
            if provider.poll() is None:
                provider.send_signal(signal.SIGINT)
        for provider in providers:
            try:
                provider.wait(timeout=10)
            except subprocess.TimeoutExpired:
                provider.kill()
                provider.wait()
        for command in reversed(cleanup):
            try:
                subprocess.run(command, check=True, timeout=9)
            except (OSError, subprocess.SubprocessError):
                pass


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    raise SystemExit(main())
