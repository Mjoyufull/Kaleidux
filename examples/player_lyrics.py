"""Read local and optionally fetch timed LRC lyrics for the player morph."""

from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import tempfile
from urllib.error import HTTPError
from urllib.parse import urlencode
from urllib.request import Request, urlopen


LRCLIB = "https://lrclib.net/api"
MAX_LRC_BYTES = 128 * 1024
MAX_REPLY_BYTES = 256 * 1024
EMPTY = ([], [])


def parse_lrc(text):
    rows = []
    offset = 0
    for line in text.lstrip("\ufeff").splitlines():
        if shift := re.fullmatch(r"\[offset:([+-]?\d{1,9})\]", line.strip(), re.IGNORECASE):
            offset = int(shift[1]) / 1000
            continue
        stamps = list(re.finditer(r"\[(\d{1,4}):(\d{1,2}(?:\.\d{1,3})?)\]", line))
        if stamps and stamps[0].start() == 0:
            lyric = line[stamps[-1].end():].strip()
            rows.extend((60 * int(stamp[1]) + float(stamp[2]), lyric) for stamp in stamps)
    rows.sort(key=lambda row: row[0])
    return [when + offset for when, _ in rows], [text for _, text in rows]


def read_lrc(path):
    with path.open("rb") as file:
        data = file.read(MAX_LRC_BYTES + 1)
    if len(data) > MAX_LRC_BYTES:
        raise ValueError("LRC file exceeds 128 KiB")
    return parse_lrc(data.decode("utf-8-sig"))


def find_local(directory, title, artists):
    if not directory or not title:
        return EMPTY
    names = [f"{artist} - {title}" for artist in dict.fromkeys((", ".join(artists), *artists)) if artist]
    names.append(title)
    for name in names:
        if "/" in name or "\x00" in name:
            continue
        try:
            when, lines = read_lrc(directory / f"{name}.lrc")
        except (OSError, ValueError):
            continue
        if when:
            return when, lines
    return EMPTY


def track_key(track):
    if not track:
        return None
    title = (track["title"] or "").strip()
    artists = tuple(track["artists"])
    # Browser MPRIS titles often include the channel artist and a video suffix.
    title = re.sub(r"\s*[\[(](?:official\s+)?(?:music video|lyric video|lyrics|audio|visuali[sz]er|video)[\])]$",
                   "", title, flags=re.IGNORECASE)
    if artists and (leader := artists[0] + " - ") and title.casefold().startswith(leader.casefold()):
        title = title[len(leader):]
    return (title, artists, track["album"] or "", round((track["duration_us"] or 0) / 1_000_000))


def query(path, options):
    request = Request(f"{LRCLIB}/{path}?{urlencode(options)}", headers={
        "User-Agent": "Kaleidux player morph (https://github.com/Mjoyufull/Kaleidux)",
        "Accept": "application/json",
    })
    try:
        with urlopen(request, timeout=5) as reply:
            data = reply.read(MAX_REPLY_BYTES + 1)
    except HTTPError as error:
        if error.code == 404:
            return None
        raise ValueError(f"Lyrics provider returned HTTP {error.code}") from None
    if len(data) > MAX_REPLY_BYTES:
        raise ValueError("Lyrics provider response exceeds 256 KiB")
    return json.loads(data)


def synced(record):
    if isinstance(record, dict) and isinstance(value := record.get("syncedLyrics"), str):
        if len(value.encode()) <= MAX_LRC_BYTES and parse_lrc(value)[0]:
            return value
    return None


def find_online(key):
    title, artists, album, length = key
    if not title or not artists:
        return None
    artist = artists[0]
    if album and length:
        record = query("get", {"track_name": title, "artist_name": artist,
                               "album_name": album, "duration": length})
        if value := synced(record):
            return value
        if isinstance(record, dict) and record.get("instrumental"):
            return None
    results = query("search", {"track_name": title, "artist_name": artist})
    if not isinstance(results, list):
        return None

    def exact(record):
        if not isinstance(record, dict):
            return False
        return (str(record.get("trackName", "")).strip().casefold() == title.strip().casefold()
                and str(record.get("artistName", "")).strip().casefold() in
                {name.strip().casefold() for name in (*artists, ", ".join(artists))}
                and (not length or (type(record.get("duration")) in (int, float)
                                    and abs(record["duration"] - length) <= 3)))

    matches = [record for record in results if exact(record)]
    matches.sort(key=lambda record: str(record.get("albumName", "")).casefold() != album.casefold())
    return next((value for record in matches if (value := synced(record))), None)


def cached_lookup(key):
    root = Path(os.environ.get("XDG_CACHE_HOME") or Path.home() / ".cache") / "kaleidux" / "lyrics"
    path = root / (sha256(json.dumps(key).encode()).hexdigest() + ".lrc")
    try:
        if (cached := read_lrc(path))[0]:
            return cached
    except (OSError, ValueError):
        pass
    text = find_online(key)
    if text is None:
        return EMPTY
    try:
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        with tempfile.NamedTemporaryFile(dir=root, mode="w", encoding="utf-8", delete=False) as file:
            temporary = Path(file.name)
            try:
                file.write(text)
                file.close()
                temporary.replace(path)
            finally:
                temporary.unlink(missing_ok=True)
        files = sorted(root.glob("*.lrc"), key=lambda entry: entry.stat().st_mtime, reverse=True)
        for old in files[256:]:
            old.unlink(missing_ok=True)
    except OSError:
        pass
    return parse_lrc(text)


class Lyrics:
    def __init__(self, file, directory, fetch):
        self.directory = directory
        self.fixed = read_lrc(file) if file else None
        self.workers = ThreadPoolExecutor(max_workers=1) if fetch else None
        self.current = None
        self.identity = None
        self.lines = EMPTY
        self.pending = None
        self.recent = {}

    def close(self):
        if self.workers:
            self.workers.shutdown(wait=False, cancel_futures=True)

    def update(self, track):
        if self.fixed is not None:
            return self.fixed, None
        key = track_key(track)
        identity = track["generation"] if track else None
        if identity != self.identity:
            self.identity = identity
            self.lines = EMPTY
        if key != self.current:
            self.current = key
            if key and not self.lines[0]:
                self.lines = self.recent.get(key, EMPTY)
                if not self.lines[0]:
                    self.lines = find_local(self.directory, track["title"], key[1])
                if not self.lines[0] and track["title"] != key[0]:
                    self.lines = find_local(self.directory, key[0], key[1])
        error = None
        if self.pending and self.pending[2].done():
            done, started_for, future = self.pending
            self.pending = None
            try:
                result = future.result()
            except (OSError, ValueError) as exc:
                result = EMPTY
                if started_for == identity:
                    error = str(exc)
            self.recent[done] = result
            if len(self.recent) > 48:
                self.recent.pop(next(iter(self.recent)))
            if started_for == identity and not self.lines[0]:
                self.lines = result
        if self.workers and not self.pending and key and key not in self.recent and not self.lines[0]:
            self.pending = key, identity, self.workers.submit(cached_lookup, key)
        return self.lines, error
