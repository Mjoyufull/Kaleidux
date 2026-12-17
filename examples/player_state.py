"""Hold track metadata and artwork through transient MPRIS gaps."""

from time import monotonic

from player_art import Artwork

TRACK_GRACE = 0.85
POSITION_JITTER_US = 1_250_000


class PlayerState:
    def __init__(self, directory, remote_art=False):
        self.track = None
        self.generation = 0
        self.missing_since = None
        self.art = Artwork(directory, remote_art)
        self.position = 0
        self.position_time = 0.0
        self.reported = None
        self.zero_samples = 0
        self.seeking_until = 0.0

    def close(self):
        self.art.close()

    def seek(self, position):
        self.position = position
        self.position_time = monotonic()
        self.seeking_until = self.position_time + 1.0

    def _new_track(self, raw):
        previous = self.track
        return (not previous
                or raw["player"] != previous["player"]
                or bool(raw.get("track_id") and previous.get("track_id")
                        and raw["track_id"] != previous["track_id"])
                or bool(raw["title"] and previous["title"] and raw["title"] != previous["title"])
                or bool(raw["artists"] and previous["artists"] and raw["artists"] != previous["artists"]))

    def _position(self, raw, now, new):
        report = raw["position_us"]
        playing = raw["state"] == "playing"
        was_playing = not new and self.track["state"] == "playing"
        previous_rate = (self.track.get("rate") or 1) if was_playing else 0
        rate = (raw.get("rate") or 1) if playing else 0
        before = self.position + round((now - self.position_time) * previous_rate * 1_000_000)
        if new:
            self.position, self.position_time = report or 0, now
            self.reported, self.zero_samples = report, 0
            self.seeking_until = 0.0
        else:
            # Some players publish zero until they have a working position
            # clock. An unchanged report should not rewind estimated playback.
            self.zero_samples = self.zero_samples + 1 if report == 0 and (self.reported or 0) > 0 else 0
            fresh = report is not None and report != self.reported and (report != 0 or self.zero_samples >= 3)
            if (fresh and self.seeking_until > now
                    and abs(report - before) > 650_000):
                fresh = False
            if fresh:
                confirming_seek = self.seeking_until > now
                self.seeking_until = 0.0
                self.reported, self.zero_samples = report, 0
                self.position = report
                if (playing and was_playing and not confirming_seek
                        and abs(report - before) < POSITION_JITTER_US):
                    self.position = round(before + (report - before) * 0.35)
                self.position_time = now
            elif rate != previous_rate:
                self.position, self.position_time = before, now
        return self._estimated_position(raw, now)

    def _estimated_position(self, raw, now):
        rate = (raw.get("rate") or 1) if raw["state"] == "playing" else 0
        elapsed = round((now - self.position_time) * rate * 1_000_000)
        value = max(0, self.position + elapsed)
        return min(value, raw["duration_us"]) if raw["duration_us"] else value

    def current(self):
        now = monotonic()
        if self.track:
            if self.missing_since is not None and now - self.missing_since > TRACK_GRACE:
                self.track = None
                return None
            return {**self.track, "position_us": self._estimated_position(self.track, now),
                    "artwork_path": self.art.current()}
        return None

    def update(self, raw, now=None):
        now = monotonic() if now is None else now
        if raw is None:
            if self.missing_since is None:
                self.missing_since = now
            if now - self.missing_since <= TRACK_GRACE:
                return self.track
            self.track = None
            return None
        self.missing_since = None
        new = self._new_track(raw)
        if new:
            self.generation += 1
        else:
            raw = {**raw, **{name: raw[name] or self.track[name]
                            for name in ("track_id", "title", "artists", "album", "duration_us")}}
        self.art.update(self.generation, raw.get("artwork_path"), raw.get("artwork_url"))
        position = self._position(raw, now, new)
        self.track = {**raw, "position_us": position, "artwork_path": self.art.current(),
                      "generation": self.generation}
        return self.track
