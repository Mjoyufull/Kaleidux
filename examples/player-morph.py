#!/usr/bin/env python3
"""Draw MPRIS track info, local album art and timed lyrics as Kaleidux morphs."""

import argparse
from bisect import bisect_right
import json
import os
from pathlib import Path
import secrets
import selectors
import subprocess
import sys


from morph_ipc import client_binary, exchange, socket_path
from player_lyrics import Lyrics


def rect_arg(value):
    try:
        rect = [float(n) for n in value.split(",")]
        x, y, width, height = rect
        if not (0 <= x < 1 and 0 <= y < 1 and 0 < width <= 1 - x and 0 < height <= 1 - y):
            raise ValueError
        return rect
    except ValueError as error:
        raise argparse.ArgumentTypeError("Use a rectangle x,y,width,height within the output") from error


def retro_layers(args, track, when, lines, action_prefix):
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
        text = " ".join(value.replace("|", " ").split())[:120]
        if not text:
            return None
        layer = f"text={text}|font={font or args.font}|colour={colour}|rect={box}"
        return f"{layer}|action={action_prefix}{action}" if action else layer

    layers = []
    if art and art.is_file() and "|" not in str(art):
        layers.append(f"image={art.absolute()}|rect={rect(0, .44, .25, .48)}")
    line = bisect_right(when, position) - 1
    previous = lines[line - 1] if line > 0 else ""
    current = lines[line] if line >= 0 else ""
    upcoming = lines[line + 1] if line + 1 < len(lines) else ""
    toggle = None
    if playing and track["can_pause"]:
        toggle = label("Ⅱ", rect(.49, .81, .12, .13), args.colour, "pause")
    elif not playing and track["can_play"]:
        toggle = label("▶", rect(.49, .81, .12, .13), args.colour, "play")
    labels = (
        label(previous, rect(0, 0, 1, .1), args.dim, font=args.lyrics_font),
        label(current, rect(0, .11, 1, .16), args.colour, font=args.lyrics_font),
        label(upcoming, rect(0, .28, 1, .1), args.dim, font=args.lyrics_font),
        label(artist, rect(.28, .44, .72, .13), args.dim),
        label(title, rect(.28, .58, .72, .19), args.colour),
        label("◀", rect(.34, .81, .12, .13), args.colour, "previous") if track["can_previous"] else None,
        toggle,
        label("▶▏", rect(.64, .81, .12, .13), args.colour, "next") if track["can_next"] else None,
    )
    return layers + [value for value in labels if value is not None]


def glass_layers(args, track, when, lines, prefix):
    if not track:
        return [], []
    left, top, width, height = args.rect

    def rect(x, y, w, h):
        return ",".join(f"{value:.6f}" for value in (left+x*width, top+y*height, w*width, h*height))

    def plate(name, box, action=None):
        spec = f"{name}|rect={rect(*box)}"
        return f"{spec}|action={prefix}{action}" if action else spec

    def label(value, box, colour, font, align="left"):
        text = " ".join(value.replace("|", " ").split())[:120]
        if text:
            return plate(f"text={text}|font={font}|colour={colour}|fit=contain|align={align}", box)
        return None

    card = [plate("glass-panel", (0, .45, 1, .55))]
    art = args.art or (Path(track["artwork_path"]) if track["artwork_path"] else None)
    if art and art.is_file() and "|" not in str(art):
        card.append(plate(f"image={art.absolute()}|fit=cover|radius=0.19", (.065, .55, .21, .37)))
        leading = .32
    else:
        leading = .10
    card.append(label(track["title"] or "", (leading, .52, .91-leading, .13), args.colour, args.font))
    card.append(label(", ".join(track["artists"]), (leading, .65, .91-leading, .09), args.dim, args.font))
    controls_x = leading if leading > .1 else .21
    if track["can_previous"]:
        card.append(plate("glass-prev", (controls_x, .79, .125, .135), "previous"))
    if track["state"] == "playing" and track["can_pause"]:
        card.append(plate("glass-pause", (controls_x+.15, .763, .166, .184), "pause"))
    elif track["state"] != "playing" and track["can_play"]:
        card.append(plate("glass-play", (controls_x+.15, .763, .166, .184), "play"))
    if track["can_next"]:
        card.append(plate("glass-next", (controls_x+.34, .79, .125, .135), "next"))

    captions = []
    if lines:
        index = bisect_right(when, (track["position_us"] or 0) / 1_000_000) - 1
        current = lines[index] if index >= 0 else ""
        previous = lines[index-1] if index > 0 else ""
        following = lines[index+1] if index+1 < len(lines) else ""
        font = args.lyrics_font or args.font
        if any((previous, current, following)):
            captions.extend((
                plate("glass-lyrics", (.04, 0, .92, .465)),
                label(previous, (.11, .053, .78, .085), args.dim, font, "center"),
                label(current, (.092, .15, .816, .158), args.colour, font, "center"),
                label(following, (.11, .321, .78, .081), args.dim, font, "center"),
            ))
    return [entry for entry in card if entry], [entry for entry in captions if entry]


def player_request(socket, player, command="status"):
    reply = exchange(socket, "media_player", {"player": player, "action": {"type": command}})
    if command == "status" and isinstance(reply, dict) and "MediaPlayer" in reply:
        return reply["MediaPlayer"]
    if command != "status" and reply == "Ok":
        return None
    raise ValueError("Unexpected desktop player response. Rebuild the daemon with cargo build --release.")


def install_group(command, group, layers):
    reply = subprocess.run([*command, "--group", group, "--", *layers],
                           capture_output=True, text=True, timeout=9)
    if reply.returncode:
        reason = reply.stderr.strip().split("\n", 1)[0]
        raise ValueError(f"{reason or 'Cannot update morph group'}. Check the release build or KLDCTL.")


def show_player(args, provider, actions):
    kldctl = client_binary()
    command = [kldctl, "morph"]
    watch = [kldctl, "morph-watch"]
    if args.socket:
        for invocation in (command, watch):
            invocation.extend(("--socket", str(args.socket)))
    if args.output:
        for invocation in (command, watch):
            invocation.extend(("--output", args.output))
    groups = {args.group: []}
    if args.style == "glass":
        groups[f"{args.group}-lyrics"] = []
    player, track, prefix = None, None, ""
    status_error = None
    socket = args.socket or socket_path()
    with subprocess.Popen(watch, stdout=subprocess.PIPE) as watcher, selectors.DefaultSelector() as events:
        events.register(watcher.stdout, selectors.EVENT_READ)
        pending = b""
        try:
            while True:
                try:
                    track = player_request(socket, args.player)
                    status_error = None
                except (OSError, ValueError) as error:
                    if str(error) != status_error:
                        status_error = str(error)
                        print(f"player-morph: {status_error}", file=sys.stderr)
                next_player = track["player"] if track else None
                if next_player != player:
                    player = next_player
                    prefix = "player-" + secrets.token_hex(4) + "."
                (when, lines), error = provider.update(track)
                if error:
                    print(f"player-morph: {error}", file=sys.stderr)
                stacks = glass_layers(args, track, when, lines, prefix) if args.style == "glass" else (
                    retro_layers(args, track, when, lines, prefix),
                )
                for group, layers in zip(groups, stacks):
                    if groups[group] != layers:
                        install_group(command, group, layers)
                        groups[group] = layers
                if not events.select(.30 if track and track["state"] == "playing" else .75):
                    continue
                chunk = os.read(watcher.stdout.fileno(), 4096)
                if not chunk:
                    if watcher.wait(timeout=2):
                        raise ValueError("Morph event subscription failed. Check the release build or KLDCTL.")
                    break
                *complete, pending = (pending + chunk).split(b"\n")
                for line in complete:
                    action = json.loads(line)["action"]
                    if player and action.startswith(prefix) and (action := action[len(prefix):]) in actions:
                        try:
                            player_request(socket, player, action)
                        except (OSError, ValueError) as error:
                            print(f"player-morph: {error}", file=sys.stderr)
        finally:
            if watcher.poll() is None:
                watcher.terminate()
            for group, layers in groups.items():
                if layers:
                    try:
                        install_group(command, group, [])
                    except (OSError, ValueError, subprocess.SubprocessError):
                        pass


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--player")
    cli.add_argument("-o", "--output")
    cli.add_argument("--socket", type=Path)
    cli.add_argument("--style", choices=("glass", "retro"), default="glass")
    lyric_source = cli.add_mutually_exclusive_group()
    lyric_source.add_argument("--lyrics", type=Path, help="Timed LRC file for the current track")
    lyric_source.add_argument("--lyrics-dir", type=Path, help="Directory of Artist - Title.lrc or Title.lrc files")
    cli.add_argument("--fetch-lyrics", action="store_true", help="Look up and cache timed lyrics from LRCLIB")
    cli.add_argument("--art", type=Path, help="Override the local album art")
    cli.add_argument("--font", default="Sans 22")
    cli.add_argument("--lyrics-font", help="Use a different font for lyrics")
    cli.add_argument("--group", default="player", help="Independent name for the player morphs")
    cli.add_argument("--colour", default="#ffffff")
    cli.add_argument("--dim", default="#aeb3c2")
    cli.add_argument("--rect", type=rect_arg, default="0.06,0.55,0.33,0.35")
    actions = ("previous", "play-pause", "next", "play", "pause")
    cli.add_argument("action", choices=("show", *actions), default="show", nargs="?")
    args = cli.parse_args()
    if "|" in args.font or "|" in (args.lyrics_font or ""):
        cli.error("The font description cannot contain |")
    if not 1 <= len(args.group) <= (57 if args.style == "glass" else 64):
        cli.error("Group name is too long for this player style")
    if args.lyrics and args.fetch_lyrics:
        cli.error("Use --lyrics or --fetch-lyrics, or combine --lyrics-dir with --fetch-lyrics")
    if args.lyrics_dir and not args.lyrics_dir.is_dir():
        cli.error(f"Lyrics directory does not exist: {args.lyrics_dir}")
    provider = None
    try:
        if args.action != "show":
            player_request(args.socket or socket_path(), args.player, args.action)
            return 0
        provider = Lyrics(args.lyrics, args.lyrics_dir, args.fetch_lyrics)
        show_player(args, provider, actions)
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
