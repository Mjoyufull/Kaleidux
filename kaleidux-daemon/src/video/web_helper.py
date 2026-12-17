"""Render a local HTML page into offscreen RGBA frames requested on stdin."""

import base64
import json
from itertools import islice
import os
from pathlib import Path
import socket
import stat
import sys

import gi

gi.require_version("Gtk", "3.0")
gi.require_version("WebKit2", "4.1")
gi.require_version("GdkPixbuf", "2.0")
from gi.repository import GdkPixbuf, Gio, GLib, Gtk, WebKit2


def main():
    path, width, height, fps, volume, bridge = sys.argv[1:]
    width, height, fps, volume = map(int, (width, height, fps, volume))
    window = Gtk.OffscreenWindow()
    window.set_default_size(width, height)
    view = WebKit2.WebView.new_with_context(WebKit2.WebContext.new_ephemeral())
    view.get_user_content_manager().add_script(WebKit2.UserScript.new(
        bridge, WebKit2.UserContentInjectedFrames.TOP_FRAME,
        WebKit2.UserScriptInjectionTime.START, None, None
    ))
    view.set_is_muted(True)
    settings = view.get_settings()
    settings.set_hardware_acceleration_policy(WebKit2.HardwareAccelerationPolicy.NEVER)
    settings.set_enable_write_console_messages_to_stdout(False)
    settings.set_media_playback_requires_user_gesture(False)
    settings.set_javascript_can_open_windows_automatically(False)
    window.add(view)
    window.show_all()

    loaded = False
    requested = False
    dirty = True
    pending = b""
    paused = True
    project = project_settings(Path(path))
    directories = {}
    media_socket = None
    media_pending = b""
    artwork_path = None
    artwork_track = None

    def damaged(*_):
        nonlocal dirty
        dirty = True
        return False

    def capture():
        nonlocal dirty, requested
        if not dirty:
            sys.stdout.buffer.write(b"I")
            sys.stdout.buffer.flush()
            requested = False
            return False
        pixbuf = window.get_pixbuf()
        if pixbuf is None:
            return True
        if (pixbuf.get_width(), pixbuf.get_height()) != (width, height):
            pixbuf = pixbuf.scale_simple(width, height, GdkPixbuf.InterpType.BILINEAR)
        if not pixbuf.get_has_alpha():
            pixbuf = pixbuf.add_alpha(False, 0, 0, 0)
        pixels = pixbuf.get_pixels()
        stride = pixbuf.get_rowstride()
        sys.stdout.buffer.write(b"F")
        if stride == width * 4:
            sys.stdout.buffer.write(pixels)
        else:
            for offset in range(0, stride * height, stride):
                sys.stdout.buffer.write(pixels[offset:offset + width * 4])
        sys.stdout.buffer.flush()
        dirty = False
        requested = False
        return False

    def send_to_page(method, value):
        js = f"globalThis.__kaleiduxWallpaper.{method}({json.dumps(value, separators=(',', ':'))})"
        view.evaluate_javascript(js, -1, None, None, None, None, None)

    def update_directory(name, value):
        previous = directories.pop(name, None)
        if previous:
            previous[0].cancel()
        previous_files = previous[1] if previous else set()
        root = Path(path).parent.resolve()
        try:
            if not isinstance(value, str) or not value.strip():
                raise ValueError
            directory = (root / value).resolve()
            if not directory.is_relative_to(root) or not directory.is_dir():
                raise ValueError
            monitor = Gio.File.new_for_path(str(directory)).monitor_directory(Gio.FileMonitorFlags.NONE, None)
        except (TypeError, ValueError, OSError, GLib.Error):
            send_to_page("directory", {"name": name, "added": [], "removed": sorted(previous_files)})
            return

        def updated(_monitor=None, source=None, _target=None, _event=None):
            if name not in directories or directories[name][0] != monitor:
                return
            old = directories[name][1]
            try:
                with os.scandir(directory) as entries:
                    files = {entry.path for entry in islice(entries, 512)
                             if entry.is_file(follow_symlinks=False)}
            except OSError:
                files = set()
            changed = {source.get_path()} & files if source else set()
            directories[name] = monitor, files
            if files != old or changed:
                send_to_page("directory", {"name": name, "added": sorted((files - old) | changed),
                                           "removed": sorted(old - files)})
        directories[name] = monitor, previous_files
        monitor.connect("changed", updated)
        updated()

    def receive_media(_fd, condition):
        nonlocal media_pending, media_socket, artwork_path, artwork_track
        try:
            chunk = media_socket.recv(16384)
            if not chunk:
                raise ConnectionError("Player subscription closed")
            *lines, media_pending = (media_pending + chunk).split(b"\n")
            if len(media_pending) > 256 * 1024:
                raise ValueError("Player event exceeds limit")
            for line in lines:
                message = json.loads(line)
                if isinstance(message, dict) and "MediaPlayer" in message:
                    track = message["MediaPlayer"]
                    fields = ("title", "artists", "album", "state", "position_us", "duration_us")
                    media = {field: track.get(field) for field in fields} if track else None
                    send_to_page("media", {"enabled": True, "track": media})
                    identity = tuple(track.get(key) for key in ("player", "track_id", "title")) if track else None
                    path = track.get("artwork_path") if track else None
                    if identity != artwork_track or (path and path != artwork_path):
                        artwork_track, artwork_path = identity, path
                        send_to_page("thumbnail", media_thumbnail(path))
                elif isinstance(message, dict) and "Error" in message:
                    raise ValueError(message["Error"])
            return True
        except BlockingIOError:
            if not condition & GLib.IO_HUP:
                return True
        except (OSError, ValueError):
            pass
        media_socket.close()
        media_socket = None
        send_to_page("media", {"enabled": False})
        send_to_page("thumbnail", media_thumbnail(None))
        return False

    def watch_media():
        nonlocal media_socket
        if project.get("kaleidux-media") is True and os.environ.get("KLD_WEB_DESKTOP_MEDIA") == "1":
            runtime = os.environ.get("XDG_RUNTIME_DIR")
            address = Path(runtime) / "kaleidux.sock" if runtime else Path("/tmp") / f"kaleidux-{os.environ.get('USER', 'kaleidux')}.sock"
            with_socket = socket.socket(socket.AF_UNIX)
            try:
                with_socket.settimeout(.1)
                with_socket.connect(str(address))
                with_socket.sendall(b'{"method":"media_player_watch","params":{"player":null}}\n')
                with_socket.setblocking(False)
            except OSError:
                with_socket.close()
            else:
                media_socket = with_socket
                GLib.io_add_watch(media_socket.fileno(), GLib.PRIORITY_DEFAULT,
                                  GLib.IO_IN | GLib.IO_HUP | GLib.IO_ERR, receive_media)
                return
        send_to_page("media", {"enabled": False})

    def directory_values(values):
        for name, value in values.items():
            property = project.get("properties", {}).get(name)
            if isinstance(property, dict) and property.get("type") == "directory":
                update_directory(name, value)

    def dispatch_request(message):
        nonlocal dirty, requested, paused, volume
        if message in (b"P", b"C"):
            paused = message == b"P"
            view.set_is_muted(paused or volume == 0)
            if loaded:
                send_to_page("pause", paused)
            return
        requested = True
        if not loaded:
            return
        if message == b"R":
            GLib.timeout_add(8, capture)
        else:
            values = json.loads(message)
            if "volume" in values:
                volume = values["volume"]
                view.set_is_muted(paused or volume == 0)
            send_to_page("input", values)
            directory_values(values.get("properties", {}))
            dirty = True
            GLib.timeout_add(8, capture)

    def request(_fd, condition):
        nonlocal pending
        chunk = b"" if condition & GLib.IO_HUP else os.read(0, 4096)
        if not chunk:
            Gtk.main_quit()
            return False
        *lines, pending = (pending + chunk).split(b"\n")
        if len(pending) > 8192:
            Gtk.main_quit()
            return False
        for line in lines:
            dispatch_request(line)
        return True

    def on_load(_view, event):
        nonlocal loaded
        if event == WebKit2.LoadEvent.FINISHED:
            first = not loaded
            loaded = True
            properties = {name: item["value"] for name, item in project.get("properties", {}).items()
                          if isinstance(item, dict) and "value" in item}
            send_to_page("start", {"fps": fps, "volume": volume, "paused": paused,
                                   "properties": {name: {"value": value} for name, value in properties.items()}})
            directory_values(properties)
            if first:
                watch_media()
            if requested:
                GLib.timeout_add(30, capture)

    def load_failed(*_):
        Gtk.main_quit()
        return True

    def navigation(_view, decision, kind):
        if kind == WebKit2.PolicyDecisionType.NEW_WINDOW_ACTION or (
            loaded and kind == WebKit2.PolicyDecisionType.NAVIGATION_ACTION
            and decision.get_navigation_action().is_user_gesture()
        ):
            decision.ignore()
            return True
        return False

    view.connect("load-changed", on_load)
    view.connect("load-failed", load_failed)
    view.connect("decide-policy", navigation)
    view.connect("web-process-terminated", load_failed)
    window.connect("damage-event", damaged)
    GLib.io_add_watch(0, GLib.PRIORITY_DEFAULT, GLib.IO_IN | GLib.IO_HUP, request)
    with Path(path).open("rb") as markup:
        data = markup.read(8 * 1024 * 1024 + 1)
    if len(data) > 8 * 1024 * 1024:
        raise ValueError("HTML wallpaper exceeds 8 MiB")
    view.load_html(data.decode("utf-8-sig"), Path(path).as_uri())
    Gtk.main()


def media_thumbnail(path):
    empty = {"thumbnail": "", "primaryColor": "#000000", "secondaryColor": "#000000",
             "tertiaryColor": "#000000", "textColor": "#ffffff", "highContrastColor": "#ffffff"}
    if not path:
        return empty
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_CLOEXEC)
        with os.fdopen(fd, "rb") as art:
            info = os.fstat(art.fileno())
            if not stat.S_ISREG(info.st_mode) or not 0 < info.st_size <= 8 * 1024 * 1024:
                return empty
            data = art.read(8 * 1024 * 1024 + 1)
            if len(data) > 8 * 1024 * 1024:
                return empty
        stream = Gio.MemoryInputStream.new_from_bytes(GLib.Bytes.new(data))
        cover = GdkPixbuf.Pixbuf.new_from_stream_at_scale(stream, 256, 256, True, None)
        valid, png = cover.save_to_bufferv("png", [], [])
        if not valid:
            return empty
        samples = cover.scale_simple(3, 1, GdkPixbuf.InterpType.BILINEAR)
        pixels = samples.get_pixels()
        channels = samples.get_n_channels()
        colors = [pixels[index * channels:index * channels + 3] for index in range(3)]
        r, g, b = colors[1]
        text = "#000000" if 0.299 * r + 0.587 * g + 0.114 * b >= 150 else "#ffffff"
        return {"thumbnail": "data:image/png;base64," + base64.b64encode(png).decode("ascii"),
                "primaryColor": "#" + colors[1].hex(), "secondaryColor": "#" + colors[0].hex(),
                "tertiaryColor": "#" + colors[2].hex(), "textColor": text, "highContrastColor": text}
    except (OSError, GLib.Error, ValueError):
        return empty


def project_settings(path):
    project = path.parent / "project.json"
    if not project.is_file():
        return {}
    try:
        with project.open("rb") as source:
            data = source.read(1024 * 1024 + 1)
        if len(data) <= 1024 * 1024:
            settings = json.loads(data).get("general", {})
            if isinstance(settings, dict):
                if not isinstance(settings.get("properties"), dict):
                    settings["properties"] = {}
                return settings
    except (ValueError, OSError, AttributeError):
        pass
    return {}


if __name__ == "__main__":
    main()
