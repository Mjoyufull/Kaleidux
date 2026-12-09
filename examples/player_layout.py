"""Read reusable layouts for the glass player."""

from dataclasses import dataclass

DEFAULT_BOUNDS = (0.06, 0.55, 0.33, 0.35)
DEFAULT_ORDER = ("shuffle", "previous", "toggle", "next", "repeat")
CARD_STYLES = {"shade": "glass-shade", "glass": "glass-panel", "none": None}

DEFAULT_RECTS = {
    "card": (0, .43, 1, .56),
    "artwork": (.065, .55, .21, .37),
    "title": (.32, .52, .59, .13),
    "artist": (.32, .65, .59, .09),
    "progress": (.32, .738, .63, .052),
    "controls": (.32, .793, .64, .166),
    "lyrics": (0, 0, 1, .47),
}
WITHOUT_ART = {
    "title": (.10, .52, .81, .13),
    "artist": (.10, .65, .81, .09),
    "progress": (.10, .738, .85, .052),
    "controls": (.21, .793, .75, .166),
}


@dataclass(frozen=True)
class PlayerLayout:
    bounds: tuple
    rects: dict
    no_art: dict
    card: str | None
    artwork: bool
    order: tuple
    align: str
    max_pitch: float

    def transport(self, rect, available):
        items = [available[name] for name in self.order if name in available]
        if not items:
            return
        x, y, width, height = rect
        pitch = min(self.max_pitch, width / len(items))
        offset = {"left": 0, "center": .5, "right": 1}[self.align]
        x += offset * (width - pitch * len(items))
        for index, (shader, action, primary) in enumerate(items):
            top = y if primary else y + height * (.017 / .166)
            size = height if primary else height * (.128 / .166)
            yield shader, (x + index * pitch, top, pitch * (.93 if primary else .79), size), action


def rectangle(values, key):
    if isinstance(values, (list, tuple)) and len(values) == 4:
        x, y, width, height = values
        if (all(type(v) in (int, float) for v in values)
                and 0 <= x < 1 and 0 <= y < 1
                and 0 < width <= 1 - x and 0 < height <= 1 - y):
            return tuple(values)
    raise ValueError(f"{key} needs a rectangle within 0..1 (x, y, width, height)")


def table(path, data, allowed):
    if not isinstance(data, dict):
        raise ValueError(f"{path} needs a TOML table")
    if unknown := set(data) - set(allowed):
        raise ValueError(f"Unknown {path} option {min(unknown)!r}")
    return data


def load_layout(path):
    recipe = {}
    if path:
        try:
            import tomllib
        except ImportError as error:
            raise ValueError("Player layout files require Python 3.11 or newer") from error
        if not path.is_file():
            raise ValueError(f"Player layout file is unavailable: {path}")
        with path.open("rb") as layout:
            data = layout.read(16 * 1024 + 1)
        if len(data) > 16 * 1024:
            raise ValueError("Player layout exceeds 16 KiB")
        recipe = table("player layout", tomllib.loads(data.decode()),
                       {"bounds", "card-style", "artwork", "rectangles", "without-artwork", "transport"})
    bounds = rectangle(recipe.get("bounds", DEFAULT_BOUNDS), "bounds")
    style = recipe.get("card-style", "shade")
    if not isinstance(style, str) or style not in CARD_STYLES:
        raise ValueError("card-style must be shade, glass or none")
    artwork = recipe.get("artwork", True)
    if not isinstance(artwork, bool):
        raise ValueError("artwork must be true or false")
    rects = {name: rectangle(values, name) for name, values in
             table("rectangles", recipe.get("rectangles", {}), DEFAULT_RECTS).items()}
    without = {name: rectangle(values, name) for name, values in
               table("without-artwork", recipe.get("without-artwork", {}), DEFAULT_RECTS).items()}
    transport = table("transport", recipe.get("transport", {}), {"order", "align", "max-pitch"})
    order = transport.get("order", DEFAULT_ORDER)
    if (not isinstance(order, (list, tuple)) or any(name not in DEFAULT_ORDER for name in order)
            or len(set(order)) != len(order)):
        raise ValueError("transport order accepts each of shuffle, previous, toggle, next and repeat once")
    align = transport.get("align", "left")
    if align not in ("left", "center", "right"):
        raise ValueError("transport align must be left, center or right")
    pitch = transport.get("max-pitch", .15)
    if type(pitch) not in (int, float) or not 0 < pitch <= 1:
        raise ValueError("transport max-pitch must be in (0, 1]")
    return PlayerLayout(bounds, DEFAULT_RECTS | rects, DEFAULT_RECTS | WITHOUT_ART | rects | without,
                        CARD_STYLES[style], artwork, tuple(order), align, pitch)


def in_rect(parent, child):
    x, y, width, height = parent
    a, b, w, h = child
    return x + a * width, y + b * height, w * width, h * height
