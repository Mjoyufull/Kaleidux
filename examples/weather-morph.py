#!/usr/bin/env python3
"""Map a condition from a local weather provider to a Kaleidux morph group."""

import argparse
import json
import math
from pathlib import Path
import re
import subprocess
import sys
import time
import tomllib
from urllib.parse import urlencode, urlsplit
from urllib.request import urlopen

from desktop_config import settings
from morph_ipc import client_binary

CONDITIONS = {
    "clear": [],
    "cloudy": ["clouds"],
    "clouds": ["clouds"],
    "drizzle": ["drizzle"],
    "fog": ["fog"],
    "light rain": ["drizzle"],
    "rain": ["rain"],
    "downpour": ["downpour"],
    "snow": ["snow"],
    "blizzard": ["blizzard"],
    "storm": ["storm", "lightning"],
    "thunderstorm": ["storm", "lightning"],
}
WEATHER_LAYERS = {"clouds", "drizzle", "rain", "rain-glass", "downpour", "snow", "blizzard", "fog", "storm"}
WEATHER_ORDER = -100

WMO = {
    **dict.fromkeys((0, 1), "clear"),
    **dict.fromkeys((2, 3), "cloudy"),
    **dict.fromkeys((45, 48), "fog"),
    **dict.fromkeys((51, 53, 55, 56, 57, 61, 80), "drizzle"),
    **dict.fromkeys((63, 66, 67, 81), "rain"),
    **dict.fromkeys((65, 82), "downpour"),
    **dict.fromkeys((71, 73, 77, 85), "snow"),
    **dict.fromkeys((75, 86), "blizzard"),
    **dict.fromkeys((95, 96, 97, 99), "thunderstorm"),
}


def live_condition(url):
    with urlopen(url, timeout=8) as response:
        payload = json.loads(response.read(65536))
    current = payload.get("current") if isinstance(payload, dict) else None
    code = current.get("weather_code") if isinstance(current, dict) else None
    if type(code) is not int or code not in WMO:
        raise ValueError("Forecast did not contain a supported current weather code")
    condition = WMO[code]
    return condition, weather_inputs(condition, current, payload.get("hourly"))


def number(mapping, name):
    value = mapping.get(name)
    return value if type(value) in (float, int) and math.isfinite(value) else 0.0


def recent_total(hourly, field, now):
    if not isinstance(hourly, dict) or not isinstance(now, str):
        return 0.0
    dates, amounts = hourly.get("time"), hourly.get(field)
    if not isinstance(dates, list) or not isinstance(amounts, list):
        return 0.0
    samples = [amount for date, amount in zip(dates, amounts)
               if isinstance(date, str) and date < now
               and type(amount) in (int, float) and math.isfinite(amount)]
    return sum(max(0.0, amount) for amount in samples[-3:])


def weather_inputs(condition, current, hourly):
    speed = number(current, "wind_speed_10m")
    direction = math.radians(number(current, "wind_direction_10m"))
    gusts = number(current, "wind_gusts_10m")
    values = {}
    if "wind_speed_10m" in current:
        # Weather stations report where the wind comes from.
        values["wind"] = -math.sin(direction) * min(1.0, max(0.0, speed) / 55)
    if "wind_gusts_10m" in current:
        values["gust"] = min(1.0, max(0.0, gusts - speed) / 38)
    if condition in ("fog", "cloudy") and "relative_humidity_2m" in current:
        values["load"] = min(1.0, max(0.0, number(current, "relative_humidity_2m") - 55) / 45)
    elif condition in ("snow", "blizzard") and ("snowfall" in current or hourly):
        snow = number(current, "snowfall")
        values["load"] = min(1.0, max(0.0, snow) * 1.7 + recent_total(hourly, "snowfall", current.get("time")) * 0.20)
    elif "precipitation" in current or hourly:
        rain = max(number(current, "rain"), number(current, "precipitation"))
        values["load"] = min(1.0, max(0.0, rain) * 0.23 + recent_total(hourly, "rain", current.get("time")) * 0.064)
    return {key: round(value, 1) + 0.0 for key, value in values.items()}


def parse_location(value):
    if isinstance(value, (tuple, list)):
        value = " ".join(map(str, value))
    if not isinstance(value, str):
        raise ValueError("Use decimal latitude and longitude, or add N/S and E/W")
    degrees = r"(\d+(?:\.\d+)?|\.\d+)\s*°?"
    cardinal = re.fullmatch(rf"\s*{degrees}\s*([NS])\s*,?\s*{degrees}\s*([EW])\s*",
                            value, re.IGNORECASE)
    if cardinal:
        lat, north, lon, east = cardinal.groups()
        latitude = float(lat) * (-1 if north.upper() == "S" else 1)
        longitude = float(lon) * (-1 if east.upper() == "W" else 1)
    else:
        try:
            latitude, longitude = map(float, value.replace(",", " ").split())
        except ValueError:
            raise ValueError("Use decimal latitude and longitude, or add N/S and E/W") from None
    if not (-90 <= latitude <= 90 and -180 <= longitude <= 180):
        raise ValueError("Invalid latitude or longitude")
    return latitude, longitude


def frame_rate(value):
    if value.casefold() == "unlimited":
        return 65535
    try:
        rate = int(value)
    except ValueError:
        rate = -1
    if not 0 <= rate <= 65535:
        raise argparse.ArgumentTypeError("Use 0, a frame rate up to 65535, or unlimited")
    return rate


def matches_weather(kldctl, output, layers, fps):
    outputs = json.loads(subprocess.check_output([kldctl, "layers", *output], timeout=9))
    expected = (layers, fps, WEATHER_ORDER) if layers else ([], 0, 0)
    return outputs and all(
        next(((group["layers"], group["fps"], group.get("order", 0)) for group in target.get("morph_groups", [])
              if group["name"] == "weather"), ([], 0, 0)) == expected
        for target in outputs
    )


def apply_condition(kldctl, output, fps, profiles, condition, inputs=None):
    layers = profiles.get(condition.strip().casefold())
    if not isinstance(layers, list) or not all(isinstance(layer, str) for layer in layers):
        raise ValueError(f"No valid layer array for {condition!r}")
    if inputs:
        layers = [with_inputs(layer, inputs) for layer in layers]
    if not matches_weather(kldctl, output, layers, fps):
        subprocess.run([kldctl, "morph", "--group", "weather", "--fps", str(fps),
                        "--order", str(WEATHER_ORDER), *output, "--", *layers],
                       check=True, timeout=9)
    return layers


def with_inputs(layer, inputs):
    name, *options = layer.split("|")
    if name not in WEATHER_LAYERS:
        return layer
    overrides = {option.partition("=")[0] for option in options}
    return "|".join([layer, *(f"{key}={value:.1f}" for key, value in inputs.items() if key not in overrides)])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, help="Read settings from [global.weather]")
    parser.add_argument("condition", nargs="?", help="clear, clouds, drizzle, fog, rain, downpour, snow, blizzard or thunderstorm")
    parser.add_argument("--location", nargs="+", metavar="COORDINATES",
                        help="Fetch live conditions from Open-Meteo")
    parser.add_argument("--source", help="Use a provider URL returning Open-Meteo weather JSON")
    parser.add_argument("--interval", type=int, default=1800, help="Seconds between live updates")
    parser.add_argument("--once", action="store_true", help="Apply one live update")
    parser.add_argument("--keep", action="store_true", help="Leave live effects active after Ctrl+C")
    parser.add_argument("--mapping", type=Path, help="TOML [conditions] table")
    parser.add_argument("--output", "-o")
    parser.add_argument("--snow-pool", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--fps", type=frame_rate, default=30)
    try:
        config = settings(sys.argv[1:], "weather")
        for option, default in (("fps", 30), ("interval", 1800), ("output", None), ("snow_pool", True)):
            if option in config:
                parser.set_defaults(**{option: config.get(option, default)})
    except (OSError, ValueError) as error:
        parser.error(str(error))
    args = parser.parse_args()
    if args.condition is None and args.location is None and args.source is None:
        args.condition = config.get("condition")
        args.location = config.get("location")
        args.source = config.get("source")
    try:
        args.fps = frame_rate(str(args.fps))
    except argparse.ArgumentTypeError as error:
        parser.error(str(error))
    conditions = dict(CONDITIONS)
    mappings = config.get("mappings", {})
    if not isinstance(mappings, dict) or any(
        not isinstance(layers, list) or any(not isinstance(layer, str) for layer in layers)
        for layers in mappings.values()
    ):
        parser.error("Use [global.weather.mappings] with arrays of layer names")
    conditions.update((name.casefold(), layers) for name, layers in mappings.items())
    if args.mapping:
        try:
            with args.mapping.open("rb") as file:
                conditions = tomllib.load(file)["conditions"]
        except (OSError, KeyError, ValueError) as error:
            parser.error(str(error))
    if not isinstance(conditions, dict):
        parser.error("Use a [conditions] table with an array of layer names for each condition")
    if sum(option is not None for option in (args.condition, args.location, args.source)) != 1:
        parser.error("Choose a condition, --location LAT LON, or --source URL")
    if type(args.interval) is not int or args.interval < 1:
        parser.error("Use a positive --interval")
    if type(args.snow_pool) is not bool:
        parser.error("Use snow-pool = true or false")
    if not args.snow_pool:
        conditions = {
            name: [layer + "|pool=false"
                   if layer.split("|")[0] in ("snow", "blizzard") and "|pool=" not in layer
                   else layer for layer in layers]
            if isinstance(layers, list) and all(isinstance(layer, str) for layer in layers)
            else layers
            for name, layers in conditions.items()
        }
    source = args.source
    if args.location is not None:
        try:
            latitude, longitude = parse_location(args.location)
        except ValueError as error:
            parser.error(str(error))
        query = urlencode({
            "latitude": latitude,
            "longitude": longitude,
            "current": ("weather_code,precipitation,rain,snowfall,relative_humidity_2m,"
                        "wind_speed_10m,wind_direction_10m,wind_gusts_10m"),
            "hourly": "rain,snowfall",
            "past_hours": 3,
            "forecast_hours": 1,
        })
        source = f"https://api.open-meteo.com/v1/forecast?{query}"
    if source and (not isinstance(source, str) or urlsplit(source).scheme not in ("http", "https")):
        parser.error("Weather sources must use HTTP or HTTPS")
    kldctl = client_binary()
    output = ["--output", args.output] if args.output else []
    applied = []
    try:
        while True:
            try:
                condition, inputs = (args.condition, {}) if args.condition is not None else live_condition(source)
                applied = apply_condition(kldctl, output, args.fps, conditions, condition, inputs)
            except (KeyError, OSError, ValueError, subprocess.SubprocessError) as error:
                print(f"weather-morph: {error}", file=sys.stderr)
                if args.once or not source:
                    return 1
            if args.once or not source:
                return 0
            time.sleep(args.interval)
    except KeyboardInterrupt:
        if source and not args.keep and not args.once and applied:
            try:
                if matches_weather(kldctl, output, applied, args.fps):
                    apply_condition(kldctl, output, args.fps, {"clear": []}, "clear")
            except (OSError, ValueError, subprocess.SubprocessError) as error:
                print(f"weather-morph: {error}", file=sys.stderr)
        return 0


if __name__ == "__main__":
    raise SystemExit(main())
