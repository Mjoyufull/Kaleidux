"""Lay out timed lyrics independently of the media card and transport."""

from player_layout import in_rect

BACKDROPS = {"none": None, "glass": "glass-lyrics", "shade": "glass-shade"}
DEFAULTS = {
    "caption": (None, "center"),
    "focus": ("glass-shade", "center"),
    "stack": ("glass-lyrics", "center"),
    "scroll": ("glass-shade", "left"),
    "karaoke": (None, "center"),
}


def rows(mode, current, near, context):
    if mode in ("caption", "karaoke", "focus"):
        return [(current, (.03, .18, .94, .58))]
    if mode == "stack":
        context = min(1, context)
    center = current if current >= 0 else near
    if context == 0:
        return [(current, (.03, .18, .94, .58))]
    rows = [(current, (.06, .35, .88, .30))]
    height = .27 / context
    for step in range(context, 0, -1):
        rows.append((center - step, (.06, .055 + (context - step) * height, .88, height * .85)))
        rows.append((center + step, (.06, .68 + (step - 1) * height, .88, height * .85)))
    return rows


def render(args, timeline, track, box, label, plate, emphasis):
    mode = args.lyrics_mode
    if not timeline.cues or mode == "off":
        return [], None
    position = (track["position_us"] or 0) / 1_000_000 + args.lyrics_offset
    current, near = timeline.at(position)
    if current < 0 and near < 0:
        return [], None
    backdrop, align = DEFAULTS[mode]
    if args.lyrics_backdrop != "auto":
        backdrop = BACKDROPS[args.lyrics_backdrop]
    if args.lyrics_align != "auto":
        align = args.lyrics_align
    font = args.lyrics_font or args.font
    active_font = args.lyrics_active_font or emphasis(font)
    colour = args.lyrics_colour or args.colour
    dim = args.lyrics_dim or args.dim
    translation, _ = args.translation_timeline.at(position)
    if current >= 0 and translation >= 0:
        translation = args.translation_timeline.cues[translation].text
    else:
        translation = ""
    text_box = in_rect(box, (0, 0, 1, .72)) if translation else box
    layers = []
    sweep = None
    for index, rect in rows(mode, current, near, args.lyrics_context):
        if not 0 <= index < len(timeline.cues):
            continue
        cue = timeline.cues[index]
        active = index == current
        highlight = None
        if active and mode == "karaoke":
            sweep = cue.progress(position, timeline.end(index))
            highlight = colour
        action = f"seek-{index}" if track["can_seek"] else None
        spec = label(cue.text, in_rect(text_box, rect), colour if active and not highlight else dim,
                     active_font if active else font, align, action, absolute=True, highlight=highlight)
        if spec:
            layers.append(spec)
    if translation:
        spec = label(translation, in_rect(box, (.06, .73, .88, .22)), args.translation_colour or dim,
                     args.translation_font or font, align, absolute=True)
        if spec:
            layers.append(spec)
    if layers and backdrop:
        layers.insert(0, plate(backdrop, box, absolute=True))
    return layers, sweep
