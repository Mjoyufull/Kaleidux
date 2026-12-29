// Separate airborne rain from water clinging to the glass.
struct Rain {
    colour: vec3<f32>,
    alpha: f32,
    offset: vec2<f32>,
    focus: f32,
}

fn rain_hash(p: vec2<f32>) -> f32 {
    let q = fract(vec3<f32>(p.xyx) * vec3<f32>(0.1031, 0.1099, 0.0973));
    let h = q + dot(q, q.yzx + 33.33);
    return fract((h.x + h.y) * h.z);
}

fn streaks(pixel: vec2<f32>, time: f32, width: f32, speed: f32, slant: f32) -> f32 {
    let horizontal = (pixel.x - pixel.y * slant) / width;
    let column = floor(horizontal);
    let seed = rain_hash(vec2<f32>(column, speed));
    let fall = (pixel.y - time * speed * mix(0.65, 1.25, seed)) / (width * 4.8) + seed;
    let cell = rain_hash(vec2<f32>(column, floor(fall)));
    let y = fract(fall) - mix(0.37, 0.67, fract(cell * 13.37));
    let flutter = sin(pixel.y * 0.009 + time * 0.91 + cell * 19.0) * WEATHER_GUST;
    let x = abs(fract(horizontal) - mix(0.17, 0.83, cell) - (y * (seed - 0.5) + flutter) * 0.10) * width;
    let tail = mix(0.08, 0.32, fract(cell * 7.13)) * RAIN_DENSITY;
    let shape = smoothstep(-tail, -tail * 0.11, y) * (1.0 - smoothstep(0.012, 0.049, y));
    return (1.0 - smoothstep(0.10, 0.62 + 0.5 * seed, x)) * shape
        * mix(0.18, 1.0, cell) * step(1.0 - RAIN_DENSITY, cell);
}

fn bead(cell: vec2<f32>, seed: f32, stretch: f32, size: f32) -> vec4<f32> {
    let drop = cell * vec2<f32>(1.0, stretch) / size;
    let edge = length(drop);
    let shape = 1.0 - smoothstep(0.64, 1.15, edge);
    let normal = drop * sqrt(max(1.0 - dot(drop, drop) * 0.8, 0.0));
    let rim = smoothstep(0.53, 0.89, edge) * shape;
    let glint = 1.0 - smoothstep(0.08, 0.53, length(drop - vec2<f32>(-0.34, -0.46)));
    let spec = glint * 0.23 + rim * (0.10 + 0.19 * max(drop.y, 0.0));
    return vec4<f32>(normal * shape * size * (1.3 + seed), spec, shape);
}

fn rivulets(pixel: vec2<f32>, time: f32, wet: f32) -> vec4<f32> {
    let scale = vec2<f32>(101.0, 216.0);
    let coarse = pixel / scale;
    let column = floor(coarse.x);
    let rate = rain_hash(vec2<f32>(column, 26.0));
    let speed = mix(0.16, 0.66, rate);
    let phase = time * (0.7 + rate * 0.6) + rate * 17.0;
    let clock = time * speed + sin(phase) * 0.095 + sin(phase * 1.82) * 0.018;
    let moved = vec2<f32>(coarse.x, coarse.y - clock - rate);
    let seed = rain_hash(floor(moved));
    let local = fract(moved) - vec2<f32>(mix(0.25, 0.75, seed), mix(0.54, 0.78, rate));
    let bend = sin(pixel.y * 0.032 + seed * 12.0) * (0.022 + wet * 0.031)
        + sin(pixel.y * 0.087 + seed * 31.0) * 0.010
        - local.y * WEATHER_WIND * 0.17;
    let at = vec2<f32>(local.x + bend, local.y) * scale;
    let tail = mix(27.0, 91.0, wet) * mix(0.55, 1.0, seed);
    let width = mix(0.85, 2.7, fract(seed * 17.3)) * (0.6 + wet);
    let stream = (1.0 - smoothstep(0.12, width, abs(at.x)))
        * smoothstep(-0.5, 5.0, -at.y) * (1.0 - smoothstep(tail * 0.36, tail, -at.y));
    let moving = bead(at, seed, mix(0.32, 0.73, rate), mix(1.5, 7.3, seed) * (0.72 + wet * 0.44));
    return (moving + vec4<f32>(vec2<f32>(at.x, at.y * -0.022) * stream,
        stream * (0.22 + wet * 0.11), stream * 0.44)) * step(0.72 - RAIN_DENSITY * 0.49, seed);
}

fn rain_specks(pixel: vec2<f32>, time: f32, wet: f32) -> vec4<f32> {
    let grid = pixel / 19.0;
    let cell = floor(grid);
    let seed = rain_hash(cell + 39.0);
    let offset = vec2<f32>(seed, fract(seed * 17.0));
    let at = (fract(grid) - mix(vec2<f32>(0.16), vec2<f32>(0.84), offset)) * 19.0;
    let pulse = fract(time * mix(0.20, 0.46, seed) + seed * 18.5);
    let droplet = bead(at, seed, 1.0, mix(0.75, 3.2, fract(seed * 51.3)) * (0.75 + wet * 0.45));
    let growth = smoothstep(0.0, 0.26, pulse) * (1.0 - smoothstep(0.80, 1.0, pulse));
    let impact = (1.0 - smoothstep(0.45, 1.2, abs(length(at) - (0.6 + pulse * 19.0))))
        * (1.0 - smoothstep(0.0, 0.28, pulse));
    return (droplet * growth + vec4<f32>(0.0, 0.0, impact * wet * 0.30, impact * 0.10))
        * step(0.94 - (wet + RAIN_DENSITY) * 0.29, seed);
}

fn rain_at(uv: vec2<f32>) -> Rain {
    let pixel = uv * frame.size;
    let time = frame.seconds;
    let wind = WEATHER_WIND * select(0.54, 0.82, RAIN_STORM)
        + WEATHER_GUST * (0.19 * sin(time * 0.43) + 0.07 * sin(time * 0.91 - uv.y * 3.7));
    let wet = clamp(WEATHER_LOAD * 0.68 + RAIN_DENSITY * (0.18 + 0.40 * smoothstep(0.0, 55.0, time))
        + select(0.0, 0.16, RAIN_STORM), 0.0, 1.0);
    let distant = streaks(pixel, time, 21.0, 390.0, wind * 0.62);
    let middle = streaks(pixel + vec2<f32>(9.0, 5.0), time, 36.0, 670.0, wind);
    let near = streaks(pixel + vec2<f32>(52.0, 17.0), time, 65.0, 1020.0, wind * 1.34);
    let surface = pixel + vec2<f32>(sin(pixel.y * 0.008 + time * 0.16) * WEATHER_GUST * 11.0, 0.0);
    let glass = rivulets(surface, time, wet)
        + rivulets(surface * 1.48 + vec2<f32>(36.0, 81.0), time * 0.68, wet) * 0.40
        + rain_specks(surface, time, wet);
    let splash = streaks(vec2<f32>(pixel.x, pixel.y * -0.40), time, 33.0, 205.0, -wind)
        * smoothstep(0.70, 1.0, uv.y) * wet;
    let light = distant * 0.11 + middle * 0.27 + near * 0.41 + glass.z * 0.72 + splash * 0.23;
    let sky = 1.0 - smoothstep(0.0, 1.02, uv.y);
    let veil = (0.055 + 0.11 * sky + wet * 0.08) * RAIN_DENSITY
        + select(0.0, 0.13 + 0.14 * sky, RAIN_STORM);
    let alpha = min(0.94, veil + light + glass.w * 0.21);
    let atmosphere = select(vec3<f32>(0.075, 0.119, 0.17), vec3<f32>(0.008, 0.014, 0.024), RAIN_STORM);
    let colour = (atmosphere * veil
        + vec3<f32>(0.62, 0.79, 0.92) * light
        + vec3<f32>(0.105, 0.18, 0.25) * glass.w * 0.21) / max(alpha, 0.01);
    let focus = smoothstep(0.06, 0.42, glass.w);
    return Rain(colour, alpha, glass.xy * (1.25 + wet * 0.76), wet * (1.0 - focus));
}
