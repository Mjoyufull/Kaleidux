"""Timed text accepted by the desktop lyric provider."""

from bisect import bisect_right
from dataclasses import dataclass
from html import unescape
from pathlib import Path
import re
from xml.etree import ElementTree

FORMATS = (".lrc", ".vtt", ".srt", ".ttml", ".dfxp")
MAX_LYRIC_BYTES = 256 * 1024
LRC_STAMP = re.compile(r"\[(\d{1,4}):(\d{1,2}(?:\.\d{1,3})?)\]")
INLINE_STAMP = re.compile(r"<((?:\d+:)?\d{1,4}:\d{1,2}(?:[.,]\d{1,3})?)>")
MARKUP = re.compile(r"</?[A-Za-z][^<>]*>")
CLOCK = re.compile(r"(\d+):(\d{1,2})(?::(\d{1,2}))?([.,]\d+)?")
UNITS = re.compile(r"(\d+(?:\.\d+)?)(h|m|s|ms)")


@dataclass(frozen=True)
class Cue:
    start: float
    end: float | None
    text: str
    markers: tuple = ()

    def progress(self, position, until):
        if position < self.start:
            return 0.0
        points = ((self.start, 0), *self.markers, (until, len(self.text)))
        left_time, left_count = points[0]
        for time, count in points[1:]:
            if time < left_time:
                continue
            if position < time:
                mix = (position - left_time) / (time - left_time)
                return (left_count + (count - left_count) * mix) / max(1, len(self.text))
            left_time, left_count = time, count
        return 1.0


@dataclass(frozen=True)
class Timeline:
    cues: tuple
    starts: tuple
    max_ends: tuple

    @classmethod
    def ordered(cls, cues):
        cues = tuple(sorted(cues, key=lambda cue: cue.start))
        ends = []
        maximum = 0.0
        for cue in cues:
            maximum = max(maximum, cue.end if cue.end is not None else float("inf"))
            ends.append(maximum)
        return cls(cues, tuple(cue.start for cue in cues), tuple(ends))

    def at(self, position):
        index = bisect_right(self.starts, position) - 1
        for row in range(index, -1, -1):
            if self.max_ends[row] <= position:
                break
            cue = self.cues[row]
            if cue.end is None or position < cue.end:
                return row, index
        return -1, index

    def end(self, index):
        cue = self.cues[index]
        if cue.end is not None:
            return cue.end
        if index + 1 < len(self.starts):
            return self.starts[index + 1]
        return max(cue.start + 3, cue.markers[-1][0] + 0.4 if cue.markers else 0)


EMPTY = Timeline((), (), ())


def timestamp(value):
    if match := CLOCK.fullmatch(value):
        a, b, c, fraction = match.groups()
        seconds = int(b) + int(a) * 60 if c is None else int(c) + int(b) * 60 + int(a) * 3600
        return seconds + (float("0" + fraction.replace(",", ".")) if fraction else 0)
    if match := UNITS.fullmatch(value):
        return float(match[1]) * {"h": 3600, "m": 60, "s": 1, "ms": .001}[match[2]]
    raise ValueError(f"Invalid lyric timestamp {value!r}")


def plain(text):
    return unescape(MARKUP.sub("", text))


def caption_parts(text, shift=0, markup=False):
    words = []
    markers = []
    last = 0
    used = 0
    for stamp in INLINE_STAMP.finditer(text):
        part = text[last:stamp.start()]
        part = plain(part) if markup else part
        words.append(part)
        used += len(part)
        markers.append((timestamp(stamp[1]) + shift, used))
        last = stamp.end()
    words.append(plain(text[last:]) if markup else text[last:])
    final = "".join(words)
    leading = len(final) - len(final.lstrip())
    final = final.strip()
    return final, tuple((time, max(0, min(len(final), offset - leading))) for time, offset in markers)


def parse_lrc(text):
    rows = []
    offset = 0
    for line in text.lstrip("\ufeff").splitlines():
        line = line.strip()
        if shift := re.fullmatch(r"\[offset:([+-]?\d{1,9})\]", line, re.IGNORECASE):
            # Positive LRC offsets advance both line and word timestamps.
            offset = int(shift[1]) / 1000
            continue
        stamps = []
        pos = 0
        while stamp := LRC_STAMP.match(line, pos):
            stamps.append(60 * int(stamp[1]) + float(stamp[2]))
            pos = stamp.end()
        if stamps:
            lyric, markers = caption_parts(line[pos:])
            rows.extend(Cue(start, None, lyric, tuple(
                (time + start - stamps[0], edge) for time, edge in markers
            )) for start in stamps)
    return Timeline.ordered(Cue(cue.start - offset, None, cue.text,
                               tuple((time - offset, edge) for time, edge in cue.markers))
                            for cue in rows)


def parse_subtitles(text):
    blocks = re.split(r"\n[ \t]*\n", text.replace("\r\n", "\n").replace("\r", "\n"))
    rows = []
    for block in blocks:
        lines = block.strip().splitlines()
        if not lines or lines[0].split(maxsplit=1)[0] in ("WEBVTT", "NOTE", "STYLE", "REGION"):
            continue
        index = 0 if "-->" in lines[0] else 1
        if len(lines) <= index or "-->" not in lines[index]:
            continue
        left, right = lines[index].split("-->", 1)
        right = right.split()
        if not right:
            continue
        try:
            start, end = timestamp(left.strip()), timestamp(right[0])
        except ValueError:
            continue
        if start < end:
            lyric, markers = caption_parts("\n".join(lines[index + 1:]), markup=True)
            rows.append(Cue(start, end, lyric, markers))
    return Timeline.ordered(rows)


def parse_ttml(text):
    if re.search(r"<!\s*(?:DOCTYPE|ENTITY)", text, re.IGNORECASE):
        raise ValueError("Lyric TTML cannot contain DTDs or entities")
    try:
        root = ElementTree.fromstring(text)
    except ElementTree.ParseError as error:
        raise ValueError(f"Invalid TTML: {error}") from error

    def children(element, base, until, depth=0):
        if depth > 32:
            raise ValueError("Lyric TTML nesting exceeds 32 levels")
        for node in element:
            kind = node.tag.rsplit("}", 1)[-1]
            start = base + timestamp(node.get("begin", "0s"))
            end = until
            if "end" in node.attrib:
                end = min(end, base + timestamp(node.attrib["end"]))
            if "dur" in node.attrib:
                end = min(end, start + timestamp(node.attrib["dur"]))
            if kind == "p" and end > start:
                parts = []
                markers = []
                length = 0
                def visit(part, level=0):
                    nonlocal length
                    if level > 32:
                        raise ValueError("Lyric TTML span nesting exceeds 32 levels")
                    text = "\n" if part.tag.rsplit("}", 1)[-1] == "br" else part.text or ""
                    if part is not node and "begin" in part.attrib:
                        markers.append((start + timestamp(part.attrib["begin"]), length))
                    parts.append(text)
                    length += len(text)
                    for child in part:
                        visit(child, level + 1)
                        parts.append(child.tail or "")
                        length += len(child.tail or "")
                visit(node)
                line = "".join(parts)
                leading = len(line) - len(line.lstrip())
                yield Cue(start, None if end == float("inf") else end, line.strip(),
                          tuple((time, max(0, pos - leading)) for time, pos in markers))
            elif kind in ("body", "div"):
                yield from children(node, start, end, depth + 1)

    return Timeline.ordered(children(root, 0, float("inf")))


def read_lyrics(path: Path):
    with path.open("rb") as file:
        data = file.read(MAX_LYRIC_BYTES + 1)
    if len(data) > MAX_LYRIC_BYTES:
        raise ValueError("Lyrics file exceeds 256 KiB")
    text = data.decode("utf-8-sig")
    suffix = path.suffix.casefold()
    if suffix == ".lrc":
        return parse_lrc(text)
    if suffix in (".vtt", ".srt"):
        return parse_subtitles(text)
    if suffix in (".ttml", ".dfxp"):
        return parse_ttml(text)
    raise ValueError(f"Unsupported lyric format {suffix!r}. Use LRC, SRT, WebVTT or TTML.")
