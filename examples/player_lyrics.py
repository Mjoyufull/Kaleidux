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


from lyric_timeline import EMPTY, FORMATS, MAX_LYRIC_BYTES, parse_lrc, read_lyrics

LRCLIB = "https://lrclib.net/api"
MAX_REPLY_BYTES = 1024 * 1024


def find_local(directory, title, artists):
    if not directory or not title:
        return EMPTY
    names = [f"{artist} - {title}" for artist in dict.fromkeys((", ".join(artists), *artists)) if artist]
    names.append(title)
    for name in names:
        if "/" in name or "\x00" in name:
            continue
        for extension in FORMATS:
            try:
                timeline = read_lyrics(directory / f"{name}{extension}")
            except (OSError, ValueError):
                continue
            if timeline.cues:
                return timeline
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
        if len(value.encode()) <= MAX_LYRIC_BYTES and parse_lrc(value).cues:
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
        if (cached := read_lyrics(path)).cues:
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
        self.fixed = read_lyrics(file) if file else None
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
        new_track = identity != self.identity
        if new_track:
            self.identity = identity
            self.lines = EMPTY
        if key != self.current or new_track:
            self.current = key
            if key and not self.lines.cues:
                self.lines = self.recent.get(key, EMPTY)
                if not self.lines.cues:
                    self.lines = find_local(self.directory, track["title"], key[1])
                if not self.lines.cues and track["title"] != key[0]:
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
            if done == key and not self.lines.cues:
                self.lines = result
        if self.workers and not self.pending and key and key not in self.recent and not self.lines.cues:
            self.pending = key, identity, self.workers.submit(cached_lookup, key)
        return self.lines, error
