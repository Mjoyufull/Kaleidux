#!/usr/bin/env python3
"""Draw MPRIS track info, local album art and timed lyrics as Kaleidux morphs."""

import argparse
import configparser
from bisect import bisect_right
from math import isfinite
import json
import os
import re
from pathlib import Path
import secrets
import selectors
import subprocess
import sys
import tempfile
from time import monotonic


from desktop_config import settings
from lyric_timeline import EMPTY, read_lyrics
from player_captions import render as captions_render
from morph_ipc import Subscription, client_binary, exchange, socket_path
from player_layout import in_rect, load_layout
from player_lyrics import Lyrics
from player_state import PlayerState


def rect_arg(value):
    try:
        rect = [float(n) for n in value.split(",")]
        x, y, width, height = rect
        if not (0 <= x < 1 and 0 <= y < 1 and 0 < width <= 1 - x and 0 < height <= 1 - y):
            raise ValueError
        return rect
    except ValueError as error:
        raise argparse.ArgumentTypeError("Use a rectangle x,y,width,height within the output") from error


def retro_layers(args, track, timeline, action_prefix):
    if not track:
        return []
    artist = ", ".join(track["artists"])
    title = track["title"] or ""
    playing = track["state"] == "playing"
    position = (track["position_us"] or 0) / 1_000_000
    art = args.art or (Path(track["artwork_path"]) if track["artwork_path"] else None)
    left, top, width, height = args.rect

    def rect(x, y, w, h):
        values = left + x * width, top + y * height, w * width, h * height
        return ",".join(f"{value:.6f}" for value in values)

    def label(value, box, colour, action=None, font=None):
        text = " ".join(value.replace("|", " ").split())[:240]
        if not text:
            return None
        layer = f"text={text}|font={font or args.font}|colour={colour}|rect={box}|align=center"
        return f"{layer}|action={action_prefix}{action}" if action else layer

    layers = []
    has_art = art and art.is_file() and "|" not in str(art)
    if has_art:
        layers.append(f"image={art.absolute()}|fit=cover|rect={rect(0, .44, .25, .48)}")
    line, near = timeline.at(position + args.lyrics_offset)
    text = lambda index: timeline.cues[index].text if 0 <= index < len(timeline.cues) else ""
    previous, current, upcoming = text(line - 1) if line >= 0 else "", text(line), text(near + 1)
    toggle = None
    if playing and track["can_pause"]:
        toggle = label("Ⅱ", rect(.49, .81, .12, .13), args.colour, "pause")
    elif not playing and track["can_play"]:
        toggle = label("▶", rect(.49, .81, .12, .13), args.colour, "play")
    text_left = .28 if has_art else 0.0
    labels = (
        label(previous, rect(0, 0, 1, .1), args.dim, font=args.lyrics_font),
        label(current, rect(0, .11, 1, .16), args.lyrics_colour or args.colour, font=args.lyrics_active_font or args.lyrics_font),
        label(upcoming, rect(0, .28, 1, .1), args.dim, font=args.lyrics_font),
        label(artist, rect(text_left, .44, 1 - text_left, .13), args.dim),
        label(title, rect(text_left, .58, 1 - text_left, .19), args.colour),
        label("◀", rect(.34, .81, .12, .13), args.colour, "previous") if track["can_previous"] else None,
        toggle,
        label("▶▏", rect(.64, .81, .12, .13), args.colour, "next") if track["can_next"] else None,
    )
    return layers + [value for value in labels if value is not None]


def glass_layers(args, track, timeline, prefix):
    if not track:
        return ([], [], [], []), None
    left, top, width, height = args.rect

    def rect(x, y, w, h):
        return ",".join(f"{value:.6f}" for value in (left+x*width, top+y*height, w*width, h*height))

    def plate(name, box, action=None, absolute=False):
        bounds = ",".join(f"{value:.6f}" for value in box) if absolute else rect(*box)
        spec = f"{name}|rect={bounds}"
        if name.startswith("glass-"):
            if args.glass_tint:
                spec += f"|tint={args.glass_tint}"
            opacity = args.glass_opacity
            if opacity is not None:
                spec += f"|opacity={opacity}"
            if not args.glass_aa:
                spec += "|aa=off"
        return f"{spec}|action={prefix}{action}" if action else spec

    def label(value, box, colour, font, align="left", action=None, absolute=False, highlight=None):
        text = " ".join(value.replace("|", " ").split())[:240]
        if text:
            spec = f"text={text}|font={font}|colour={colour}|fit=contain|align={align}"
            if highlight:
                spec += f"|sweep-colour={highlight}"
            return plate(spec, box, action, absolute)
        return None

    layout = args.layout
    art = args.art or (Path(track["artwork_path"]) if track["artwork_path"] else None)
    has_art = layout.artwork and art and art.is_file() and "|" not in str(art)
    rects = layout.rects if has_art else layout.no_art
    lyric_rect = args.lyrics_rect or in_rect(args.rect, rects["lyrics"])
    card = [plate(layout.card, rects["card"])] if layout.card else []
    if has_art:
        card.append(plate(f"image={art.absolute()}|fit=cover|radius=0.19", rects["artwork"]))
    card.append(label(track["title"] or "", rects["title"], args.colour, emphasis(args.font)))
    card.append(label(", ".join(track["artists"]), rects["artist"], args.dim, args.font))
    playing = track["state"] == "playing"
    repeat = track.get("repeat")
    shuffle = track.get("shuffle")
    items = {}
    if shuffle is not None and args.extended_controls:
        items["shuffle"] = ("glass-shuffle-active" if shuffle else "glass-shuffle", "shuffle", False)
    if track["can_previous"]:
        items["previous"] = ("glass-prev", "previous", False)
    if (playing and track["can_pause"]) or (not playing and track["can_play"]):
        items["toggle"] = ("glass-pause" if playing else "glass-play", "pause" if playing else "play", True)
    if track["can_next"]:
        items["next"] = ("glass-next", "next", False)
    if repeat is not None and args.extended_controls:
        styles = {"off": "glass-repeat", "playlist": "glass-repeat-active", "track": "glass-repeat-track"}
        items["repeat"] = (styles[repeat], "repeat", False)
    controls = [plate(name, box, action) for name, box, action in layout.transport(rects["controls"], items)]
    progress = []
    if track["duration_us"] and args.progress:
        progress.append(plate("glass-progress", rects["progress"],
                              "scrub" if track["can_seek"] else None))

    captions, sweep = captions_render(args, timeline, track, lyric_rect, label, plate, emphasis)
    stacks = ([entry for entry in card if entry], controls, captions, progress) if args.card else ([], [], captions, [])
    return stacks, sweep


def desktop_font():
    root = Path(os.environ.get("XDG_CONFIG_HOME") or Path.home() / ".config")
    for toolkit in ("gtk-4.0", "gtk-3.0"):
        settings = configparser.ConfigParser(interpolation=None)
        try:
            settings.read(root / toolkit / "settings.ini", encoding="utf-8")
            if font := settings.get("Settings", "gtk-font-name", fallback="").strip():
                return font
        except (OSError, ValueError, configparser.Error):
            continue
    return "Sans 22"


def emphasis(font):
    family, _, size = font.rpartition(" ")
    if size.replace(".", "", 1).isdigit() and family:
        return f"{family} Bold {size}" if "bold" not in family.casefold() else font
    return f"{font} Bold"


def player_request(socket, player, command="status", **values):
    action = {"type": command, **values}
    reply = exchange(socket, "media_player", {"player": player, "action": action})
    if command == "status" and isinstance(reply, dict) and "MediaPlayer" in reply:
        return reply["MediaPlayer"]
    if command != "status" and reply == "Ok":
        return None
    raise ValueError("Unexpected desktop player response. Rebuild the daemon with cargo build --release.")


def install_group(socket, output, group, layers, order, enter, surface):
    presentation = {"order": order, "enter_ms": enter}
    if surface:
        presentation["surface"] = {"layer": surface}
    reply = exchange(socket, "layers_set", {
        "stage": "morph", "layers": layers, "output": output, "group": group,
        "presentation": presentation,
    }, timeout=9)
    if reply != "Ok":
        raise ValueError("Unexpected response to player morph update")


def show_player(args, provider, actions, state):
    watch = [client_binary(), "morph-watch"]
    socket = args.socket or socket_path()
    watch.extend(("--socket", str(socket)))
    if args.output:
        watch.extend(("--output", args.output))
    groups = {args.group: (20, 240 if args.style == "glass" else 0, [])}
    if args.style == "glass":
        groups[f"{args.group}-controls"] = (21, 170, [])
        groups[f"{args.group}-lyrics"] = (22, 260, [])
        groups[f"{args.group}-progress"] = (21, 170, [])
    generation, player, track, prefix = None, None, None, ""
    last_progress = None
    last_sweep = None
    last_playing = None
    status_error = None
    with subprocess.Popen(watch, stdout=subprocess.PIPE) as watcher, selectors.DefaultSelector() as events:
        events.register(watcher.stdout, selectors.EVENT_READ)
        try:
            player_events = Subscription(socket, "media_player_watch", {"player": args.player})
        except (OSError, ValueError):
            player_events = None
        responses = player_events.initial if player_events else []
        # Sample periodically for players that omit some MPRIS notifications.
        next_sample = monotonic() + 2 if player_events else 0
        if player_events:
            events.register(player_events.connection, selectors.EVENT_READ)
        pending = b""
        try:
            while True:
                try:
                    for response in responses:
                        if "MediaPlayer" in response:
                            state.update(response["MediaPlayer"])
                        elif "Error" in response:
                            raise ValueError(response["Error"])
                    if monotonic() >= next_sample:
                        state.update(player_request(socket, args.player))
                    status_error = None
                except (OSError, ValueError) as error:
                    if str(error) != status_error:
                        status_error = str(error)
                        print(f"player-morph: {status_error}", file=sys.stderr)
                if monotonic() >= next_sample:
                    next_sample = monotonic() + (2 if player_events else 0.75)
                responses = []
                track = state.current()
                player = track["player"] if track else None
                next_generation = track["generation"] if track else None
                if next_generation != generation:
                    generation = next_generation
                    prefix = "player-" + secrets.token_hex(4) + "."
                now = monotonic()
                if track and track["state"] == "playing":
                    last_playing = now
                visible = args.visibility == "present" or (
                    last_playing is not None and now - last_playing < args.linger
                ) or (track and track["state"] == "playing")
                visible_track = track if visible else None
                timeline, error = provider.update(visible_track)
                if error:
                    print(f"player-morph: {error}", file=sys.stderr)
                if args.style == "glass":
                    stacks, sweep = glass_layers(args, visible_track, timeline, prefix)
                else:
                    stacks, sweep = (retro_layers(args, visible_track, timeline, prefix),), None
                previous_lyrics = groups.get(f"{args.group}-lyrics", (0, 0, []))[2]
                for group, layers in zip(groups, stacks):
                    order, enter, previous = groups[group]
                    if previous != layers:
                        # Replacing a cue or refreshing cover art should not
                        # fade out all of the already visible text and controls.
                        animate = enter if not previous else 0
                        try:
                            install_group(socket, args.output, group, layers, order, animate, args.surface)
                        except ValueError as error:
                            # A player can publish a cover that is present while
                            # still being written, or encoded in an unknown format.
                            if not any(layer.startswith("image=") for layer in layers):
                                raise
                            print(f"player-morph: {error}", file=sys.stderr)
                            visible_layers = [layer for layer in layers if not layer.startswith("image=")]
                            install_group(socket, args.output, group, visible_layers, order, animate, args.surface)
                        groups[group] = order, enter, layers
                if args.style == "glass" and stacks[-1]:
                    progress = round(min(1, max(0, (track["position_us"] or 0) / track["duration_us"])), 4)
                    if (generation, progress) != last_progress:
                        reply = exchange(socket, "layer_inputs", {
                            "group": f"{args.group}-progress", "output": args.output,
                            "data": [progress, 0, 0, 0],
                        })
                        if reply != "Ok":
                            raise ValueError("Unexpected response to player progress update")
                        last_progress = generation, progress
                else:
                    last_progress = None
                if sweep is not None:
                    progress = round(sweep, 3)
                    if last_sweep != progress or previous_lyrics != stacks[2]:
                        exchange(socket, "layer_inputs", {
                            "group": f"{args.group}-lyrics", "output": args.output,
                            "data": [progress, 0, 0, 0],
                        })
                        last_sweep = progress
                else:
                    last_sweep = None
                playing = track and track["state"] == "playing"
                timeout = .75
                if playing:
                    timeout = .05 if sweep is not None else .30
                    position = (track["position_us"] or 0) / 1_000_000 + args.lyrics_offset
                    index = bisect_right(timeline.starts, position)
                    next_times = list(timeline.starts[index:index + 1])
                    active, _ = timeline.at(position)
                    if active >= 0 and (end := timeline.cues[active].end) is not None:
                        next_times.append(end)
                    if next_times:
                        rate = max(.01, track.get("rate") or 1.0)
                        timeout = min(timeout, max(.004, (min(next_times) - position) / rate - (monotonic() - now)))
                timeout = min(timeout, max(0.0, next_sample - monotonic()))
                ready = {key.fileobj for key, _ in events.select(timeout)}
                if player_events and player_events.connection in ready:
                    try:
                        responses = player_events.read()
                    except (OSError, ValueError):
                        events.unregister(player_events.connection)
                        player_events.close()
                        player_events = None
                if watcher.stdout not in ready:
                    continue
                chunk = os.read(watcher.stdout.fileno(), 4096)
                if not chunk:
                    if watcher.wait(timeout=2):
                        raise ValueError("Morph event subscription failed. Check the release build or KLDCTL.")
                    break
                *complete, pending = (pending + chunk).split(b"\n")
                for line in complete:
                    event = json.loads(line)
                    action = event["action"]
                    if not player or not action.startswith(prefix):
                        continue
                    action = action[len(prefix):]
                    try:
                        if action in actions:
                            player_request(socket, player, action)
                        elif action == "scrub" and track["duration_us"]:
                            fraction = min(1, max(0, event["position"][0]))
                            position = round(fraction * track["duration_us"])
                            seek_position(socket, player, track, position)
                            state.seek(position)
                        elif action == "shuffle" and track.get("shuffle") is not None:
                            player_request(socket, player, "shuffle", enabled=not track["shuffle"])
                        elif action == "repeat" and track.get("repeat") is not None:
                            next_mode = {"off": "playlist", "playlist": "track", "track": "off"}
                            player_request(socket, player, "repeat", mode=next_mode[track["repeat"]])
                        elif action.startswith("seek-") and (index := action[5:]).isascii() and index.isdecimal():
                            index = int(index)
                            if 0 <= index < len(timeline.cues):
                                seconds = max(0, timeline.cues[index].start - args.lyrics_offset)
                                position = round(seconds * 1_000_000)
                                seek_position(socket, player, track, position)
                                state.seek(position)
                    except (OSError, ValueError) as error:
                        print(f"player-morph: {error}", file=sys.stderr)
        finally:
            if player_events:
                player_events.close()
            if watcher.poll() is None:
                watcher.terminate()
            for group, (order, _, layers) in groups.items():
                if layers:
                    try:
                        install_group(socket, args.output, group, [], order, 0, args.surface)
                    except (OSError, ValueError, subprocess.SubprocessError):
                        pass


def seek_position(socket, player, track, position):
    if track["track_id"]:
        player_request(socket, player, "seek-to", position_us=position, track_id=track["track_id"])
    else:
        player_request(socket, player, "seek", offset_us=position - (track["position_us"] or 0))


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--config", type=Path, help="Read settings from [global.player]")
    cli.add_argument("--player")
    cli.add_argument("-o", "--output")
    cli.add_argument("--socket", type=Path)
    cli.add_argument("--surface", choices=("bottom", "top", "overlay"),
                     help="Place player groups on separate Wayland surfaces")
    cli.add_argument("--style", choices=("glass", "retro"), default="glass")
    cli.add_argument("--progress", action=argparse.BooleanOptionalAction, default=True,
                     help="Show the glass player's seek bar")
    cli.add_argument("--extended-controls", action=argparse.BooleanOptionalAction, default=True,
                     help="Show shuffle and repeat when the player exposes them")
    cli.add_argument("--visibility", choices=("present", "playing"), default="present")
    cli.add_argument("--linger", type=float, default=3, help="Seconds to stay visible after playback pauses")
    cli.add_argument("--card", action=argparse.BooleanOptionalAction, default=True)
    cli.add_argument("--lyrics-rect", type=rect_arg, help="Independent glass lyric bounds x,y,width,height")
    cli.add_argument("--lyrics-mode", choices=("scroll", "focus", "stack", "caption", "karaoke", "off"),
                     default="scroll", help="Select a scrolling, focused, stacked, caption or karaoke layout")
    lyric_source = cli.add_mutually_exclusive_group()
    lyric_source.add_argument("--lyrics", type=Path, help="Timed LRC, SRT, WebVTT or TTML file")
    lyric_source.add_argument("--lyrics-dir", type=Path, help="Directory of timed lyric files named by artist and title")
    cli.add_argument("--fetch-lyrics", action="store_true", help="Look up and cache timed lyrics from LRCLIB")
    cli.add_argument("--remote-art", action=argparse.BooleanOptionalAction, default=False,
                     help="Fetch HTTP artwork URLs supplied by the desktop player")
    cli.add_argument("--glass-tint", help="Glass tint in #RRGGBB or #RRGGBBAA")
    cli.add_argument("--glass-opacity", type=float, help="Glass material opacity multiplier from 0 to 1")
    cli.add_argument("--glass-aa", action=argparse.BooleanOptionalAction, default=True,
                     help="Supersample the glass controls and backgrounds (default on)")
    cli.add_argument("--art", type=Path, help="Override the local album art")
    cli.add_argument("--font", default=desktop_font())
    cli.add_argument("--lyrics-font", help="Use a different font for lyrics")
    cli.add_argument("--lyrics-active-font")
    cli.add_argument("--lyrics-colour")
    cli.add_argument("--lyrics-dim")
    cli.add_argument("--lyrics-align", choices=("auto", "left", "center", "right"), default="auto")
    cli.add_argument("--lyrics-backdrop", choices=("auto", "none", "glass", "shade"), default="auto")
    cli.add_argument("--lyrics-context", type=int, default=2)
    cli.add_argument("--lyrics-offset", type=float, default=0.0, help="Seconds to advance lyric timing")
    cli.add_argument("--translation", type=Path, help="Optional second timed lyric file")
    cli.add_argument("--translation-font")
    cli.add_argument("--translation-colour")
    cli.add_argument("--group", default="player", help="Independent name for the player morphs")
    cli.add_argument("--colour", default="#ffffff")
    cli.add_argument("--dim", default="#cedbeb")
    cli.add_argument("--rect", type=rect_arg, help="Override the player bounds on the output")
    cli.add_argument("--layout", type=Path, help="TOML recipe for the glass player's layout")
    actions = ("previous", "play-pause", "next", "play", "pause")
    cli.add_argument("action", choices=("show", *actions), default="show", nargs="?")
    try:
        defaults = settings(sys.argv[1:], "player")
        for action in cli._actions:
            name = action.dest.replace("_", "-")
            if name not in defaults or action.dest in ("config", "action"):
                continue
            value = defaults[name]
            if action.dest in ("rect", "lyrics_rect") and isinstance(value, list):
                value = ",".join(map(str, value))
            if action.type:
                if isinstance(value, str):
                    value = action.type(value)
                elif not (action.type is float and type(value) in (float, int)
                          or action.type is int and type(value) is int):
                    raise ValueError(f"Invalid player setting {name}: {value}")
            if isinstance(value, Path):
                value = value.expanduser()
            if action.choices and value not in action.choices:
                raise ValueError(f"Invalid player setting {name}: {value}")
            if isinstance(action.default, bool) and not isinstance(value, bool):
                raise ValueError(f"Player setting {name} requires true or false")
            if action.type is None and not isinstance(action.default, bool) and not isinstance(value, str):
                raise ValueError(f"Player setting {name} requires text")
            cli.set_defaults(**{action.dest: value})
    except (OSError, ValueError, argparse.ArgumentTypeError) as error:
        cli.error(str(error))
    args = cli.parse_args()
    if not 0 <= args.linger <= 3600:
        cli.error("Use a linger time between 0 and 3600 seconds")
    if args.style == "retro" and (args.lyrics_rect is not None or not args.card or args.translation
                                  or args.lyrics_mode in ("caption", "karaoke")):
        cli.error("Independent lyrics, translation, caption and karaoke need the glass player")
    if not 0 <= args.lyrics_context <= 4 or not isfinite(args.lyrics_offset):
        cli.error("Use 0 to 4 context lines and a finite lyric offset")
    if args.glass_opacity is not None and not 0 <= args.glass_opacity <= 1:
        cli.error("Glass opacity must be in 0..1")
    for colour in (args.glass_tint, args.colour, args.dim, args.lyrics_colour,
                   args.lyrics_dim, args.translation_colour):
        if colour is not None and not re.fullmatch(r"#[0-9a-fA-F]{6}(?:[0-9a-fA-F]{2})?", colour):
            cli.error("Use colours in #RRGGBB or #RRGGBBAA format")
    if any("|" in (font or "") for font in
           (args.font, args.lyrics_font, args.lyrics_active_font, args.translation_font)):
        cli.error("The font description cannot contain |")
    if not 1 <= len(args.group) <= (55 if args.style == "glass" else 64):
        cli.error("Group name is too long for this player style")
    for field in ("art", "lyrics", "lyrics_dir", "layout", "translation"):
        if value := getattr(args, field):
            setattr(args, field, value.expanduser())
    if args.lyrics and args.fetch_lyrics:
        cli.error("Use --lyrics or --fetch-lyrics, or combine --lyrics-dir with --fetch-lyrics")
    if args.lyrics_dir and not args.lyrics_dir.is_dir():
        cli.error(f"Lyrics directory does not exist: {args.lyrics_dir}")
    if args.layout and args.style != "glass":
        cli.error("Layout recipes apply to the glass player")
    provider = None
    try:
        if args.action != "show":
            player_request(args.socket or socket_path(), args.player, args.action)
            return 0
        args.layout = load_layout(args.layout)
        args.translation_timeline = read_lyrics(args.translation) if args.translation else EMPTY
        if args.rect is None:
            args.rect = args.layout.bounds
        if args.lyrics_mode == "off":
            provider = Lyrics(None, None, False)
        else:
            provider = Lyrics(args.lyrics, args.lyrics_dir, args.fetch_lyrics)
        with tempfile.TemporaryDirectory(prefix="kaleidux-player-") as directory:
            state = PlayerState(Path(directory), args.remote_art)
            try:
                show_player(args, provider, actions, state)
            finally:
                state.close()
        return 0
    except KeyboardInterrupt:
        return 0
    except (OSError, ValueError, subprocess.SubprocessError) as error:
        cli.exit(1, f"player-morph: {error}\n")
    finally:
        if provider:
            provider.close()


if __name__ == "__main__":
    raise SystemExit(main())
