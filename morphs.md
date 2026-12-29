# Shaders and morphs

Kaleidux draws the wallpaper and its transhader first, then runs the shader
stack, then composites morphs on top. Shaders sample the previous pass.
Morphs add colour and alpha and can also draw with the wallpaper cleared.

```sh
./target/release/kldctl shader mono crt
./target/release/kldctl morph 'text=Kaleidux|font=Sans Bold 28|rect=0.03,0.03,0.25,0.07' heart
./target/release/kldctl layers -o all
./target/release/kldctl clear
./target/release/kldctl shader
./target/release/kldctl morph
```

Commands target the main output by default. Shaders can hold up to eight
passes. An output can have up to 64 morphs sharing a 96 MiB texture budget.
Use `--fps 0` for passive layers that only redraw on
input or wallpaper changes. A positive rate requests periodic redraws.
`--fps unlimited` follows display callbacks on Wayland. `pause` freezes
shader clocks and `resume` continues from the held time.

The bottom-right glass heart marks the current wallpaper as a favorite.
Click to toggle it. When loved, it plays the animation and settles pink.
Right-click for a blue soft dislike, then right-click again to skip the
wallpaper in automatic selection. Hold the right button for half a second
to rate it on another display.
The animation also plays on arrival at a loved wallpaper by default.
Use `love-heart`, `love-heart-position` and `love-heart-animate-on-show` in
`[global]` to configure it. `kldctl love` and `kldctl unlove` update it too.

Use `rect=x,y,width,height` to place a morph in normalized output
coordinates. Shader morphs receive local UVs. Use `font=` for a Pango system
font description and `colour=#RRGGBB` for text colour. Pango shapes text using
installed fonts and fallbacks, and Cairo rasterizes the glyphs in the daemon.
`font=bitmap` selects the classic ASCII look from [font8x8](https://github.com/dhepper/font8x8).

Use `--group NAME` to update a widget independently. Composed groups draw
above the unnamed stack. Higher `--order` values draw in front, with ties
sorted by group name. Use `--enter-ms` for a short slide on positioned
layers, with a fade for built-ins and WGSL. A passive group returns to event-driven redraws when
the animation ends. Omit the layers to clear one group. A layout arranges
the supplied layers in order. Explicit
`rect=` values override their cells. Layouts accept `row`, `column` or
`grid:COLUMNS`, with optional normalized `--bounds` and `--gap`.

On Wayland and X11, `action=` binds primary clicks, `secondary=` binds right
clicks, and `scroll-up=` and `scroll-down=` bind vertical scroll. A binding
uses its morph's rectangle or layout cell. Overlapping buttons use the topmost
matching morph. A press and release must land inside the same button.
`kldctl morph-watch` emits the action, gesture, output and local coordinates
as JSON lines.

```sh
./target/release/kldctl morph --group controls --order 10 --enter-ms 220 \
    --layout row --bounds 0.05,0.8,0.3,0.07 \
    'text=Previous|action=previous' 'text=Next|action=next|secondary=menu'
./target/release/kldctl morph-watch
```

`morph_group(json)` in Rhai accepts a layer selection with `stage` set to
`"morph"`, a `group` name and the `layers` array. Its optional `layout` has
`columns`, `bounds` and `gap`. Zero columns uses a row and one uses a column.
Its optional `presentation` has `order` and `enter_ms`.
Use the existing `on_morph_action(action, output, x, y)` hook or
`morph-watch` to act on your bindings.

Install a reusable widget with a TOML recipe. The recipe can specify a
group, output, anchor, size, margins, layout and variables. File paths
start in the recipe's directory. Each widget can receive its own
`frame.data` and `control()` values independently.

```sh
./target/release/kldctl widget examples/widgets/status.toml --var 'title=Battery'
./target/release/kldctl react --group status '{"data":[0.55,0,0,0]}'
./target/release/kldctl widget examples/widgets/status.toml --clear
```

The `battery` morph reads the native power provider. WGSL can use
`frame.power.xy` and GLSL can use `kldPower.xy`. The x value is charge
from 0 to 1, and y is 1 while on battery and 0 on external power.
Unavailable values are -1. Power is sampled while a shader uses it or a
battery policy is enabled.

## Wayland surfaces

Use `--surface bottom`, `--surface top` or `--surface overlay` on a named
group to give it its own Wayland surface. It follows the group's rectangles
or widget anchor and uses its own frame callbacks. A passive group redraws
when its inputs or layout change. The wallpaper can continue using its
direct video path. `frame --composited` captures the wallpaper surface.
Use a compositor screenshot to include separate surfaces.

The Wayland layer determines stacking between separate surfaces. The
compositor controls ordering within the same layer. `--order` controls
composed groups. Additive blending over the wallpaper uses a composed group.

Use `--panel top`, `right`, `bottom` or `left` when a surface's bounds span
that edge. Its thickness becomes the reserved space. Use `--keyboard` to
let the compositor focus the surface when clicked. While it has focus,
`morph-watch` emits `key_press` and `key_release` with the group, XKB keysym,
key code and modifiers. Click another application to leave the panel.

Recipes accept `surface`, `panel` and `keyboard`. IPC and Rhai use
`presentation.surface` with `layer`, optional `panel` and optional `keyboard`.

```sh
./target/release/kldctl widget examples/widgets/panel.toml
./target/release/kldctl widget examples/widgets/level.toml --var 'title=Volume'
./target/release/kldctl react --group level '{"data":[0.65,0,0,0]}'
./target/release/kldctl morph-watch
./target/release/kldctl widget examples/widgets/panel.toml --clear
./target/release/kldctl widget examples/widgets/level.toml --clear
```

## Wallpaper rules

```toml
[[global.layer-rules]]
path = "~/Pictures/night"
shaders = ["crt", "pan"]
morphs = ['text=Night|font=Sans 26|rect=0.03,0.03,0.18,0.07']
fps = 0

[[global.layer-rules]]
path = "~/Pictures/night/city.png"
shaders = ["mono"]
```

The most specific matching path wins for each stage. An empty stack in a
rule suppresses that stage. The manual stack comes back when the wallpaper
leaves the rule.

A standalone `.kldscene.toml` can use a `background` and up to eight
ordered layers in total. Its paths are relative to the scene. Set
`layers` with ordinary morph strings, bitmaps or shader paths. The
background can be omitted. See [reactive.kldscene.toml](./examples/scenes/reactive.kldscene.toml).

On Wayland, `layer = "top"` or `layer = "overlay"` in an output section
lets a morph-only surface show the desktop through its transparent areas.
Leave that output's wallpaper path unset or clear it with `kldctl clear`.

Workshop scenes support image position, rotation, scale, opacity, tint,
additive blending and cursor parallax. The scene reader loads local bitmap and TEX assets
through image materials, system-font labels, and one sphere emitter per
particle object. An emitter can use size, lifetime, and velocity ranges
and gravity. Use declared project properties to override values on load.
Skipped objects are counted in the daemon log.

```sh
./target/release/kldctl workshop examples/scenes/workshop-sparks --property 'caption=Evening'
./target/release/kldctl workshop examples/scenes/workshop-sparks --property showcaption=false
```

Use `parallax=auto` in a wallpaper shader rule to look for a sibling
`name.depth.png` beside `name.jpg` or `name.png`. Depth uses the image's
cover crop, margins and tiling. A missing map uses the procedural
parallax effect.

## Shader files

Use local `.wgsl`, `.frag`, `.glsl`, `.fs` or `.fsh` files. The
`set` and `shader-wallpaper` commands can display a shader on its own.
Named WGSL effects live in `$XDG_CONFIG_HOME/kaleidux/shaders/` and morphs
in `$XDG_CONFIG_HOME/kaleidux/morphs/`.

```wgsl
fn layer(uv: vec2<f32>) -> vec4<f32> {
    let hit = distance(uv, frame.pointer.xy) < 0.06;
    return vec4<f32>(0.12, 0.62, 1.0, select(0.0, 0.75, hit));
}
```

- `uv` starts at the top left. `frame.size` is the physical output size.
- `frame.seconds` is the animation time. `frame.timing.xy` holds the delta and frame number.
- `frame.progress` is the transhader position, from 0 to 1. It is 1 in steady state.
- `frame.pointer` holds x, y and primary and secondary button states. `frame.data` holds four provider-defined numbers.
- `frame.cursor.xy` glides toward the pointer. `.z` is the active amount and goes back to zero after leave. GLSL calls this `kldCursor`.
- `control(0u)` through `control(31u)` read 32 additional values. Update them together with `kldctl react '{"controls":[0.2,0.6]}'`. Missing elements in a supplied array reset to zero.
- `frame.date` holds the local year, month (1–12), day and seconds since midnight. It updates on rendered frames. Use `kldctl react '{"date":[2026,11,27,43200]}'` to override it and `kldctl react '{"live_date":true}'` to return to the local clock.
- `audio_band(0u)` through `audio_band(63u)` read the spectrum.
- A shader in the effects stack can read the previous image with `sample(uv)`. Morphs return linear RGB and straight alpha. Use `blend=additive` on a morph to add its alpha-weighted colour over what's already drawn.

GLSL accepts a fragment `main()` or Shadertoy's `mainImage()`. Shadertoy
inputs include `iResolution`, `iTime`, `iTimeDelta`, `iFrame`, `iFrameRate`,
`iMouse`, and `iDate`. On the effects stack, `iChannel0` is the previous
image. Shader wallpapers and GLSL morphs can bind four local image
channels. Paths in `channel0=` through `channel3=` are relative to the shader
file or absolute. `kldPointer`, `kldData`, `kldAudio(index)` and
`kldControl(index)` are available
in both modes.

`kldctl set` also recognizes screen shaders that declare `uniform sampler2D tex`
and runs them over the active wallpaper. The adapter provides `tex`,
`v_texcoord`, `time` and `full_size`. Set an explicit animation rate with
`kldctl shader --fps unlimited /path/to/shader.frag` when the shader uses time.

```sh
kldctl shader-wallpaper 'desktop.frag|channel0=sky.png|channel1=clouds.png'
kldctl morph 'badge.frag|channel2=/home/me/art.png|rect=0.04,0.08,0.12,0.12'
```

Save a Shadertoy JSON export with inline pass code as `name.shadertoy.json`.
Kaleidux runs Common, Buffer A through D, Cubemap, and Image in that order.
A buffer channel reads the current frame after its producer has run.
Self-reads and reads from later buffers use the previous frame.
Copy image assets next to the export and use relative `filepath` entries
or mirror the export's `media/` paths. Channels support 2D images, buffers,
local video, cubemaps, and live audio. A static cubemap uses six equal square faces
with the name of the first face followed by `_1` through `_5` for the
remaining faces. Their order is +X, -X, +Y, -Y, +Z, -Z.
A Cubemap pass calls `mainCubemap` for each of the six faces at up to
512×512. Use the pass's output ID to sample it from another pass.
For video, set `"ctype": "video"` and give a relative `filepath` to a local
MP4, MOV, WebM or Matroska clip. Kaleidux uses `ffmpeg` to prepare it at
480×270 and 15 fps. The clip loops on the shader clock. Clips can be up
to 12 seconds and share the 96 MiB asset budget with the other channels.
Use `audio`, `music`, `musicstream`, or `mic` inputs for the daemon's
configured desktop source. The texture is 512×2 with spectrum at y=0.25
and mono waveform at y=0.75. Sampling supports nearest or linear and
clamp or repeat.
At large resolutions the buffer targets downscale together to fit a
192 MiB budget. Image still renders at output resolution.

```sh
./target/release/kldctl shader-wallpaper examples/shadertoy/spectrum.shadertoy.json
```

Use `kldctl shader /path/to/preset.slangp` for RetroArch Slang presets.
Keep the preset's referenced shaders and images in place. Set parameter
overrides in the preset file. Pass scaling, history, feedback, lookup
textures, and includes use librashader. The output is SDR. Presets requiring
more than 512 MiB of render targets at the active output size fall back
to the unfiltered image. The full and Wayland builds include the
`retroarch-shaders` feature.

Use `./target/release/kldctl shader /path/to/preset.glslp` for RetroArch
GLSL presets. The `retroarch-shaders` feature handles combined `VERTEX` and
`FRAGMENT` shaders, custom vertex math, pass scaling, `feedback_pass`, and
declared float parameters. Use `--fps 60` for animated presets on a still
wallpaper. Keep referenced files with the preset. If you use the diagnostic
native mpv GL overlay, enable your
layers before setting the video so it starts with composed GL. The glass
heart has its own Wayland surface and also works with the native overlay.

## Input providers and player morph

```sh
kldctl shader 'parallax=/home/me/depth.png|intensity=0.7'
kldctl shader 'auto-pan|intensity=0.6'
kldctl react '{"pointer":[0.7,0.4,0,0],"data":[1,0,0,0]}'
kldctl morph spectrum
kldctl morph --group visualizer 'audio-orbit|rect=0.1,0.64,0.19,0.3' --fps unlimited
kldctl morph --group status 'pulse|rect=0.8,0.7,0.1,0.18' --fps 60
python3 examples/reactivity.py --audio -o DP-1
python3 examples/reactivity.py --pointer -o DP-1
python3 examples/player-morph.py --font 'Sans 24'
python3 examples/player-morph.py play-pause
```

`auto-pan` and its alias `pan` ease a crop toward the pointer. `parallax`
moves near and far parts at different speeds. Use `parallax=PATH` with a
16-bit grayscale depth image for scene-specific depth. Both effects track
the pointer over the wallpaper, ease back to center on leave and stop
redrawing after settling. Use `intensity=0..1` to adjust the movement.
Use `pointer=false` to drive these effects from an external provider.
Send `{"pointer_active":false}` with `kldctl react` to recenter.

To bake depth for a still image, use the [shiftpaper CLI](https://github.com/CPritch/shiftpaper).
`fetch-model` downloads a model once. `bake` prints the matching colour
PNG first and the 16-bit depth PNG second. Use those two paths together.

```sh
shiftpaper fetch-model
shiftpaper bake ~/Pictures/forest.jpg --out ~/.cache/kaleidux-depth
kldctl set ~/.cache/kaleidux-depth/HASH.color.png
kldctl shader "parallax=$HOME/.cache/kaleidux-depth/HASH.depth16.png|intensity=0.7"
```

Sibling `*.depth.png` files are excluded from the slideshow and can be generated
with `./target/release/kldctl -Syy --depth-tool "$PWD/examples/shiftpaper-depth.sh"`.
Use the matching source image and depth map for alignment.
For another depth provider, save its map as a grayscale 16-bit PNG with
white for near objects and black for far objects.

For other layers, `pointer=true` receives local pointer events over the
layer's rectangle or the whole wallpaper when it has no rectangle.
`kldctl morph 'pointer|rect=0.2,0.2,0.6,0.6'`
sets an input region without drawing artwork. The example provider can
get desktop audio from a PulseAudio or PipeWire monitor via GStreamer.
Other applications can send input through IPC.

Set `desktop-audio = true` in `[global]` to use the desktop audio
monitor directly. Optional `desktop-audio-source` selects a PulseAudio
or PipeWire Pulse source. The default is `@DEFAULT_MONITOR@`.
Capture runs while a visible shader reads spectrum data or a local HTML
wallpaper is playing. It stops when playback is paused or those
wallpapers are cleared. The external provider works without that setting.

Local HTML wallpapers get `wallpaperRegisterAudioListener` and the
`wallpaperPropertyListener` callbacks for general properties, user
properties and pause. The optional `project.json` beside the page supplies
initial values. Use `web-interactive = true` to receive desktop pointer
movement, clicks and scroll on a web wallpaper. The audio bridge supplies
128 values by repeating the 64 bands for each channel.

Workshop directory properties can point at folders inside the web project.
The page receives full paths through `userDirectoryFilesAddedOrChanged`
and `userDirectoryFilesRemoved` on load and after local edits. Start Kaleidux
with `KLD_WEB_DESKTOP_MEDIA=1` and set `"kaleidux-media": true` under
`general` in the project's `project.json` to send desktop media status,
metadata, playback, timeline and local album art to that page. Timeline
values are sampled on MPRIS changes. Album art is resized to fit within
256×256. [Wallpaper Engine web API](https://docs.wallpaperengine.io/en/web/audio/media.html)

```sh
./target/release/kldctl workshop examples/scenes/web-clock
./target/release/kldctl web '{"accent":"#2e857d","seconds":true}' --volume 0
./target/release/kldctl web
```

The glass player has floating text, fitted cover art, and glass transport
controls. Track details, controls, and lyrics animate independently. Use
`--style retro` for the original layout.

- `--lyrics-mode scroll` shows the active line and nearby lines with a left
  alignment and an eased upward motion. This is the default.
- `--lyrics-mode focus` shows one centered line.
- `--lyrics-mode stack` centers the previous, current, and next lines.
- `--lyrics-mode caption` shows the active line without a backdrop.

Click a visible lyric in the glass player to seek. Use
`--lyrics-mode off` to hide lyrics. Text uses the font set in GTK 4 or GTK 3 settings.
`--font` and `--lyrics-font` override it. Use `--group`, `--rect`,
`--colour`, `--dim` and `--art` to customize the player. For a separate
lyrics overlay, combine `--no-card` with `--lyrics-rect x,y,width,height`.

```sh
./target/release/kldctl player
./target/release/kldctl player list
./target/release/kldctl player focus firefox
./target/release/kldctl player focus
./target/release/kldctl player-watch
./target/release/kldctl player play-pause
./target/release/kldctl player seek -10
python3 examples/player-morph.py --fetch-lyrics --lyrics-mode scroll
python3 examples/player-morph.py --fetch-lyrics --lyrics-mode focus --lyrics-font 'Sans 24'
python3 examples/player-morph.py --fetch-lyrics --lyrics-mode stack
python3 examples/player-morph.py --no-card --lyrics-mode caption --fetch-lyrics \
    --lyrics-rect 0.15,0.85,0.70,0.10
python3 examples/player-morph.py --style retro
```

The examples use `target/release/kldctl` from the checkout when available.
Pass `KLDCTL` to choose a different binary. `--fetch-lyrics` sends the track
title, artist, album and duration to LRCLIB and caches matched timed lyrics
under `$XDG_CACHE_HOME/kaleidux/lyrics` or `~/.cache/kaleidux/lyrics`. Use
`--lyrics PATH` for a timed LRC, SRT, WebVTT, or basic TTML/DFXP file up to
256 KiB. Use `--lyrics-dir DIR` for files named `Artist - Title` or
`Title` with one of those extensions and combine it with
`--fetch-lyrics` to fetch tracks missing locally. [LRCLIB API](https://lrclib.net/docs)

`kldctl player` prints JSON with track info, position, duration, artwork
references and supported controls, or `null` when no player matches. It
prefers playing players, then paused players. Use `player focus NAME` to set
the default for the running daemon and `player focus` to return to automatic
selection. An explicit `--player NAME` overrides focus for that request.
The example preserves local artwork and timed lyrics through metadata
gaps on the same track. Desktop mpv appears when it exports
an MPRIS service through a plugin. [mpv-mpris](https://github.com/hoyon/mpv-mpris)

### Configured morphs

Run `python3 examples/desktop-morphs.py` after starting the daemon. Add
`[[global.morphs]]` for each widget recipe. Widget recipe paths are relative
to the config file unless absolute. Enable `[global.player]` and
`[global.weather]` separately. Restart the helper after editing its settings.

```toml
[global.player]
enable = true
visibility = "playing"
linger = 3
style = "glass"
lyrics-mode = "caption"
fetch-lyrics = true

[global.weather]
enable = true
location = [51.5, -0.12]

[global.weather.mappings]
rain = ["rain|load=0.8"]
clear = []
```

`player-watch` writes the initial player and emits an updated snapshot after
a bus owner change, player property change or seek. Add `--player NAME` to
watch a specific desktop player. Each line contains `{"MediaPlayer": ...}`
with `null` when no player matches. Position is sampled with the snapshot.
The player morph uses these updates and advances its clock at the reported
playback rate. It also samples position every few seconds to correct players
that omit notifications.

```sh
./target/release/kldctl window-watch
```

On Hyprland or Sway, this streams the initial window list and changes to
it. Windows report their ID, title, app ID, output, geometry in desktop
coordinates, and focus, fullscreen and maximized state where available.
The daemon reads the compositor socket from its session environment.
These updates are available to scripts through the `window_watch` IPC
request. The daemon shares the source while clients are connected and
closes it after the last client leaves.

Run `python3 examples/fullscreen-pause.py` to pause wallpaper playback while
the focused window is fullscreen. `--output` selects which screen to watch.
The helper uses a named inhibitor and clears it when it exits.

The glass layout shows a seek bar when duration is available. It also shows
shuffle and repeat when the player exports those controls. Use
`--no-progress` or `--no-extended-controls` to hide them. On Wayland,
`--surface bottom` gives the player independent surfaces so eligible video
can continue its direct presentation path.

```sh
python3 examples/player-morph.py --layout examples/widgets/player-dock.toml --fetch-lyrics
python3 examples/player-morph.py --lyrics-mode karaoke --lyrics-offset 0.12 --fetch-lyrics
python3 examples/player-morph.py --style retro --remote-art
```

Use `--lyrics-backdrop glass`, `--lyrics-colour`, `--lyrics-active-font`,
`--lyrics-align`, or `--translation PATH` to change the caption treatment.
Karaoke uses inline LRC/WebVTT or TTML span timestamps when present and
sweeps the line between cue times otherwise. `--lyrics-offset` advances
captions by the requested seconds. The player keeps a private copy of
local artwork and can fetch HTTP covers advertised by the player with
`--remote-art`. Use `--glass-tint '#8eadd8'` and `--glass-opacity 0.7`
to tune the glass, or put those values in `[global.player]`.

Copy the TOML recipe to adjust individual card, artwork, text, transport,
progress and lyric rectangles. `bounds` uses normalized output coordinates.
Each rectangle inside the recipe is relative to those bounds. Add
`[without-artwork]` overrides for tracks without covers, or set
`artwork = false` to always use that layout. `card-style` accepts `shade`,
`glass` or `none`. `transport.order` takes the controls you want to show
in their drawing order. `align` places them inside the controls rectangle.
`max-pitch` caps their horizontal spacing as a fraction of the player width.
`--rect` overrides the recipe's output bounds. Recipes require Python 3.11
or newer.

```sh
./target/release/kldctl player seek-to 42
./target/release/kldctl player shuffle on
./target/release/kldctl player repeat playlist
```

Text morphs accept `fit=contain` and `align=left`, `align=center`, or `align=right` to
preserve glyph proportions. Image morphs also accept `fit=cover` and a
corner `radius=0..0.5` relative to their shorter edge.

## Nested widgets and smoothing

A widget recipe may use `[content]` with `axis = "row"`, `"column"`, or
`"overlay"` and nested `items`. Rows and columns distribute available space
by `weight` after subtracting `gap`. An overlay paints children in recipe
order in the same area. `padding = [x, y]` insets a node. A leaf supplies
`layer` and takes its rectangle from that layout.

```sh
./target/release/kldctl widget examples/widgets/glass-instruments.toml
./target/release/kldctl react --group instruments '{"data":[0.72,0,0,0]}'
./target/release/kldctl morph --group demo 'pulse|aa=4x|rect=0.8,0.64,0.12,0.16'
./target/release/kldctl shader fxaa
```

`aa=4x` evaluates a WGSL morph at four rotated subpixel positions and
resolves coverage. It is enabled by default for WGSL morphs, including glass
and bitmap morphs. The favorite heart samples its original soft opacity field
on both the independent Wayland surface and the composed renderer. The wider
translucent areas at the sides and bottom are part of the glass shape.
Set `aa=off` on a layer to reduce its rendering cost. Single-pass WGSL wallpaper
supersampling remains opt-in. Use `--no-glass-aa` to disable it for the player's glass.
Wallpaper FXAA is a spatial shader pass and is off until added to the shader stack.

## Custom control commands

An executable called `kldctl-NAME` on `PATH` can be run with
`./target/release/kldctl run NAME -- ARGUMENTS`. Kaleidux passes arguments
directly and sets `KLD_SOCKET` to the selected daemon. Extensions can call
the same CLI, or use the JSON IPC for named morph groups, group-specific
`react` inputs, and `morph-watch` events. The bundled Python client uses
this protocol for live player updates.

## Weather effects

Rain includes wind-driven streaks, beads, splashes, and runoff with trails.
Thunderstorms darken the wallpaper and use heavier rain and branching
lightning. Snow and blizzards have separate flake depths, gusts, and a
build-up along the bottom. The `rain-glass` shader refracts the wallpaper
through the water. Weather has its own group with order `-100`, behind
the player and other default-order groups.

```sh
python3 examples/weather-morph.py rain
python3 examples/weather-morph.py thunderstorm
python3 examples/weather-morph.py clouds
./target/release/kldctl morph --group weather --order -100 --fps 30 'blizzard|wind=-0.6|gust=0.8|load=0.7'
python3 examples/weather-morph.py clear
./target/release/kldctl shader rain-glass --fps 30
./target/release/kldctl shader
python3 examples/weather-morph.py --location '51.5° N, 0.12° W'
python3 examples/weather-morph.py snow --no-snow-pool
```

`--mapping` takes a TOML file with a `[conditions]` table. Each condition
maps to an array of ordered morphs. For example `rain = ["rain", "fog"]`.
`--location` polls every 30 minutes. The helper maps wind speed and direction
to `wind` (-1 to 1), gusts to `gust` (0 to 1), and current and recent
precipitation to `load` (0 to 1). Fog and clouds use humidity for `load`.
Snow accumulates at the lower edge by default. Disable it with
`--no-snow-pool`, `snow-pool = false` under `[global.weather]`, or
`snow|pool=false` on a layer.
`--source URL` accepts the same response, with only `current.weather_code`
required. Add values to a layer string to override them. [Open-Meteo API](https://open-meteo.com/en/docs)

The weather process keeps the last successful effect when the
forecast is unavailable. Ctrl+C clears the live effect it applied. Use
`--keep` to leave it up or `--once` to apply a single update.

## Smooth video loops

Set `smooth-loop = { duration-ms = 450 }` in `[global]`, `[any]`, or an
output section to blend the last displayed frame into the next pass of
the video. Add `transition = "fade"` to choose a different transhader.
Set `reveal-map = "path/to/map.png"` to use a reveal map at the seam. Relative
paths start in the config directory.
Use `duration-ms = 0` to disable an inherited setting. Loop blends keep
the current slideshow position and duration. This uses the composed
libmpv path when libmpv renders the wallpaper.

## Rhai and IPC

```rhai
shaders(["crt"], 0, "*");
morphs(["text=Kaleidux", "heart"], -1, "eDP-1");
react("{\"pointer\":[0.7,0.4,0,0],\"output\":\"eDP-1\"}");

fn on_morph_action(action, output, x, y) {
    if action == "next" { next(output); }
}
```

Use `layers_set`, `layers_query` and `layer_inputs` over the Unix socket.
Omitted input values retain their previous values. Rates use 0 for passive
layers and 65535 for unlimited animation.

```json
{"method":"layers_set","params":{"output":"all","stage":"shader","layers":["mono","crt"],"fps":0}}
{"method":"layer_inputs","params":{"output":"eDP-1","audio":[0.1,0.2],"data":[1,0,0,0]}}
{"method":"layers_query","params":{"output":"all"}}
{"method":"morph_watch","params":{"output":"DP-1"}}
{"method":"media_player","params":{"player":null,"action":{"type":"status"}}}
```

The watch connection replies with `"Ok"` and then one JSON event per line
until it closes. Omit `output` to follow all outputs. For example, an event
can be `{"output":"DP-1","action":"next","gesture":"primary","position":[0.5,0.25]}`.
The media player request returns `{"MediaPlayer":null}` or a status object
under the same key. Relative seek uses `{"type":"seek","offset_us":-10000000}`.

Use `kldctl frame --composited --file output.png` to capture the rendered
wallpaper and its shaders and morphs. This works with shader-only and
morph-only outputs. Use `--max-size` to resize the export. The PNG contains
the Kaleidux render surface. Independent Wayland surfaces such as the
favorite button are outside that surface. The native mpv overlay requires
the composed mpv path for capture. `kldctl frame` still captures the base
media frame for scripts that prepare reveal maps.
Choose a new `.png` filename for `--file`.

```json
{"method":"frame","params":{"output":"DP-1","composited":true,"max_size":1280}}
```
