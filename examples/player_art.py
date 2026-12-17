"""Keep a private copy of the current cover, including optional HTTP artwork."""

from concurrent.futures import ThreadPoolExecutor
from http.client import HTTPException
import os
from pathlib import Path
import stat
from time import monotonic
from urllib.parse import urlsplit
from urllib.request import Request, urlopen

MAX_ART_BYTES = 32 * 1024 * 1024
MAX_HTTP_ART_BYTES = 8 * 1024 * 1024
RETRY_SECONDS = 15


def fetch(url):
    try:
        deadline = monotonic() + 5
        request = Request(url, headers={"User-Agent": "Kaleidux"})
        with urlopen(request, timeout=3) as reply:
            if (urlsplit(reply.url).scheme not in ("http", "https")
                    or not reply.headers.get_content_type().startswith("image/")):
                return None
            data = bytearray()
            while chunk := reply.read1(64 * 1024):
                if monotonic() > deadline or len(data) + len(chunk) > MAX_HTTP_ART_BYTES:
                    return None
                data.extend(chunk)
        return data if is_cover(data) else None
    except (OSError, HTTPException, ValueError):
        return None


def is_cover(data):
    return (data.startswith((b"\x89PNG\r\n\x1a\n", b"\xff\xd8\xff", b"GIF87a", b"GIF89a"))
            or data.startswith(b"RIFF") and data[8:12] == b"WEBP")


class Artwork:
    def __init__(self, directory, remote):
        self.directory = directory
        self.worker = ThreadPoolExecutor(max_workers=1) if remote else None
        self.generation = None
        self.source = None
        self.url = None
        self.loaded_url = None
        self.pending = None
        self.retry_at = 0.0
        self.path = None
        self.revision = 0

    def close(self):
        if self.worker:
            self.worker.shutdown(wait=False, cancel_futures=True)

    def update(self, generation, path, url):
        if self.generation != generation:
            self.generation, self.source, self.url = generation, None, None
            self.path, self.loaded_url, self.retry_at = None, None, 0.0
        if path:
            self.copy_local(path)
        if self.worker and url and len(url) <= 4096 and url != self.url:
            try:
                scheme = urlsplit(url).scheme
            except ValueError:
                return
            if scheme in ("http", "https"):
                self.url, self.retry_at = url, 0.0

    def current(self):
        if self.pending and self.pending[2].done():
            generation, url, future = self.pending
            self.pending = None
            if generation == self.generation and url == self.url and self.source is None:
                data = future.result()
                if data and self.store(data):
                    self.loaded_url = url
                self.retry_at = monotonic() + RETRY_SECONDS
        if (self.worker and self.source is None and self.url and self.url != self.loaded_url
                and not self.pending and monotonic() >= self.retry_at):
            self.pending = self.generation, self.url, self.worker.submit(fetch, self.url)
        return self.path

    def copy_local(self, path):
        try:
            fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
            with os.fdopen(fd, "rb") as file:
                info = os.fstat(file.fileno())
                if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= MAX_ART_BYTES:
                    return
                source = path, info.st_ino, info.st_mtime_ns, info.st_size
                if source == self.source:
                    return
                data = file.read(MAX_ART_BYTES + 1)
            if 0 < len(data) <= MAX_ART_BYTES and self.store(data):
                self.source = source
        except OSError:
            pass

    def store(self, data):
        # A unique name invalidates Kaleidux's layer cache. Retain one previous
        # cover while an in-flight layer request finishes reading it.
        revision = self.revision + 1
        path = self.directory / f"cover-{revision}"
        try:
            with path.open("xb") as file:
                file.write(data)
            (self.directory / f"cover-{revision - 2}").unlink(missing_ok=True)
        except OSError:
            path.unlink(missing_ok=True)
            return False
        self.revision, self.path = revision, str(path)
        return True
