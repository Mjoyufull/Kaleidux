// Separate airborne rain from water clinging to the glass.
struct Rain {
    colour: vec3<f32>,
    alpha: f32,
    offset: vec2<f32>,
}

fn rain_hash(p: vec2<f32>) -> f32 {
    let q = fract(vec3<f32>(p.xyx) * vec3<f32>(0.1031, 0.1099, 0.0973));
    let h = q + dot(q, q.yzx + 33.33);
    return fract((h.x + h.y) * h.z);
}

fn streaks(pixel: vec2<f32>, time: f32, width: f32, speed: f32, slant: f32) -> f32 {
    let horizontal = (pixel.x + pixel.y * slant) / width;
    let column = floor(horizontal);
    let seed = rain_hash(vec2<f32>(column, speed));
    let fall = (pixel.y - time * speed * mix(0.65, 1.25, seed)) / (width * 4.1);
    let cell = rain_hash(vec2<f32>(column, floor(fall)));
    let x = abs(fract(horizontal) - mix(0.19, 0.81, cell)) * width;
    let y = fract(fall) - 0.47;
    let length = mix(0.08, 0.40, seed) * RAIN_DENSITY;
    let head = (1.0 - smoothstep(0.05, 0.54 + seed, x)) * (1.0 - smoothstep(length * 0.44, length, abs(y)));
    return head * mix(0.16, 0.90, cell) * step(1.0 - RAIN_DENSITY, cell);
}

fn bead(cell: vec2<f32>, seed: f32, stretch: f32, size: f32) -> vec4<f32> {
    let drop = cell * vec2<f32>(1.0, stretch) / size;
    let edge = length(drop);
    let shape = 1.0 - smoothstep(0.79, 1.08, edge);
    let normal = drop * sqrt(max(1.0 - dot(drop, drop) * 0.8, 0.0));
    let rim = smoothstep(0.53, 0.89, edge) * shape;
    let glint = 1.0 - smoothstep(0.08, 0.53, length(drop - vec2<f32>(-0.34, -0.46)));
    let spec = glint * 0.85 + rim * (0.24 + 0.4 * max(drop.y, 0.0));
    return vec4<f32>(normal * shape * size * (1.3 + seed), spec, shape);
}

fn beads(pixel: vec2<f32>, time: f32) -> vec4<f32> {
    let coarse = pixel / vec2<f32>(84.0, 108.0);
    let column = floor(coarse.x);
    let rate = rain_hash(vec2<f32>(column, 26.0));
    let moved = vec2<f32>(coarse.x, coarse.y - time * mix(0.19, 0.85, rate));
    let seed = rain_hash(floor(moved));
    let local = fract(moved) - vec2<f32>(mix(0.27, 0.74, seed), 0.34);
    let bend = sin(local.y * 5.8 + seed * 11.0) * 0.044 * max(local.y, 0.0);
    let at = vec2<f32>(local.x + bend, local.y) * vec2<f32>(84.0, 108.0);
    let drag = (1.0 - smoothstep(0.20, 1.7, abs(at.x)))
        * smoothstep(-0.5, 6.0, -at.y) * (1.0 - smoothstep(11.0, 54.0, -at.y));
    let moving = bead(at, seed, mix(0.38, 0.75, rate), mix(1.8, 6.4, seed));
    let fine = pixel / 29.0;
    let speck = rain_hash(floor(fine) + 39.0);
    let at_rest = (fract(fine) - vec2<f32>(mix(0.19, 0.81, speck), mix(0.16, 0.78, fract(speck * 17.0)))) * 29.0;
    let still = bead(at_rest, speck, 1.0, mix(0.8, 2.7, speck));
    return (moving + vec4<f32>(0.0, 0.0, drag * 0.13, drag * 0.18)) * step(1.0 - RAIN_DENSITY, seed)
        + still * step(0.86 - RAIN_DENSITY * 0.3, speck);
}

fn rain_at(uv: vec2<f32>) -> Rain {
    let pixel = uv * frame.size;
    let time = frame.seconds;
    let wind = 0.13 + 0.045 * sin(time * 0.38);
    let distant = streaks(pixel, time, 18.0, 390.0, wind * 0.64);
    let middle = streaks(pixel + vec2<f32>(9.0, 5.0), time, 31.0, 670.0, wind);
    let near = streaks(pixel + vec2<f32>(52.0, 17.0), time, 54.0, 1050.0, wind * 1.4);
    let glass = beads(pixel, time);
    let light = distant * 0.11 + middle * 0.31 + near * 0.55 + glass.z * 0.74;
    let veil = (0.05 + 0.10 * (1.0 - smoothstep(0.0, 1.0, uv.y))) * RAIN_DENSITY;
    let alpha = min(0.94, veil + light + glass.w * 0.21);
    let colour = (vec3<f32>(0.075, 0.119, 0.17) * veil
        + vec3<f32>(0.62, 0.79, 0.92) * light
        + vec3<f32>(0.105, 0.18, 0.25) * glass.w * 0.21) / max(alpha, 0.01);
    return Rain(colour, alpha, glass.xy);
}
