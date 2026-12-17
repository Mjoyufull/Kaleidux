#!/usr/bin/env python3
"""Pause Kaleidux when a focused window is fullscreen on Hyprland or Sway."""

import argparse
from pathlib import Path
import secrets
import signal
import subprocess

from morph_ipc import Subscription, client_binary, socket_path


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--socket", type=Path, default=socket_path())
    parser.add_argument("--output", help="Watch fullscreen windows on this output")
    parser.add_argument("--maximized", action="store_true", help="Also pause for maximized windows")
    args = parser.parse_args()
    command = [client_binary(), "--socket", str(args.socket)]
    reason = "fullscreen:" + secrets.token_hex(4)
    paused = False
    feed = None

    def stop(*_):
        raise KeyboardInterrupt

    signal.signal(signal.SIGTERM, stop)
    try:
        feed = Subscription(args.socket, "window_watch", None)
        feed.connection.settimeout(None)
        snapshots = feed.initial
        while True:
            for snapshot in snapshots:
                if "Error" in snapshot:
                    raise ValueError(snapshot["Error"])
                blocked = any(
                    window["focused"]
                    and (window["fullscreen"] or (args.maximized and window["maximized"]))
                    and (args.output is None or window["output"] == args.output)
                    for window in snapshot["windows"]
                )
                if blocked != paused:
                    subprocess.run([*command, "inhibit" if blocked else "uninhibit", reason],
                                   check=True, timeout=5, stdout=subprocess.DEVNULL)
                    paused = blocked
            snapshots = feed.read()
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        parser.exit(1, f"fullscreen-pause: {error}\n")
    finally:
        if feed:
            feed.close()
        if paused:
            try:
                subprocess.run([*command, "uninhibit", reason], timeout=5,
                               stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            except (OSError, subprocess.SubprocessError):
                pass


if __name__ == "__main__":
    raise SystemExit(main())
