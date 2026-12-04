"""Local Kaleidux IPC helpers for the bundled morph examples."""

import json
import os
from pathlib import Path
import socket


def client_binary():
    release = Path(__file__).resolve().parents[1] / "target/release/kldctl"
    return os.environ.get("KLDCTL") or (str(release) if release.is_file() else "kldctl")


def socket_path():
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    if runtime:
        return Path(runtime) / "kaleidux.sock"
    user = os.environ.get("USER", "kaleidux")
    return Path("/tmp") / f"kaleidux-{user}.sock"


def exchange(path, method, params):
    request = json.dumps({"method": method, "params": params}).encode() + b"\n"
    with socket.socket(socket.AF_UNIX) as connection:
        connection.settimeout(2.5)
        connection.connect(str(path))
        connection.sendall(request)
        with connection.makefile("rb") as reply:
            payload = reply.read(256 * 1024 + 1)
    if len(payload) > 256 * 1024:
        raise ValueError("Kaleidux response is too large")
    response = json.loads(payload)
    if isinstance(response, dict) and "Error" in response:
        raise ValueError(response["Error"])
    return response
