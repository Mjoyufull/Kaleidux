"""Local Kaleidux IPC helpers for the bundled morph examples."""

import json
import os
from pathlib import Path
import socket

MAX_REPLY = 256 * 1024


def client_binary():
    release = Path(__file__).resolve().parents[1] / "target/release/kldctl"
    return os.environ.get("KLDCTL") or (str(release) if release.is_file() else "kldctl")


def socket_path():
    if path := os.environ.get("KLD_SOCKET"):
        return Path(path)
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    if runtime:
        return Path(runtime) / "kaleidux.sock"
    user = os.environ.get("USER", "kaleidux")
    return Path("/tmp") / f"kaleidux-{user}.sock"


def exchange(path, method, params, timeout=2.5):
    request = json.dumps({"method": method, "params": params}).encode() + b"\n"
    with socket.socket(socket.AF_UNIX) as connection:
        connection.settimeout(timeout)
        connection.connect(str(path))
        connection.sendall(request)
        with connection.makefile("rb") as reply:
            payload = reply.read(MAX_REPLY + 1)
    if len(payload) > MAX_REPLY:
        raise ValueError("Kaleidux response is too large")
    response = json.loads(payload)
    if isinstance(response, dict) and "Error" in response:
        raise ValueError(response["Error"])
    return response


class Subscription:
    def __init__(self, path, method, params):
        self.connection = socket.socket(socket.AF_UNIX)
        self.pending = b""
        try:
            self.connection.settimeout(2.5)
            self.connection.connect(str(path))
            request = {"method": method}
            if params is not None:
                request["params"] = params
            self.connection.sendall(json.dumps(request).encode() + b"\n")
            self.initial = self.read()
            while not self.initial:
                self.initial = self.read()
            ack = self.initial.pop(0)
            if ack != "Ok":
                raise ValueError(ack.get("Error", "Unexpected subscription response")
                                 if isinstance(ack, dict) else "Unexpected subscription response")
        except (OSError, ValueError):
            self.close()
            raise

    def read(self):
        data = self.connection.recv(16384)
        if not data:
            raise ConnectionError("Kaleidux closed the subscription")
        *lines, self.pending = (self.pending + data).split(b"\n")
        if len(self.pending) > MAX_REPLY or any(len(line) > MAX_REPLY for line in lines):
            raise ValueError("Kaleidux event is too large")
        return [json.loads(line) for line in lines]

    def close(self):
        self.connection.close()
