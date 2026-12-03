fn vapour_hash(point: vec2<f32>) -> f32 {
    let q = fract(point * vec2<f32>(0.1031, 0.11369) + 0.618);
    return fract((q.x + q.y) * (19.19 + dot(q, q.yx)));
}

fn vapour_noise(point: vec2<f32>) -> f32 {
    let cell = floor(point);
    let uv = fract(point);
    let blend = uv * uv * (3.0 - 2.0 * uv);
    let upper = mix(vapour_hash(cell), vapour_hash(cell + vec2<f32>(1.0, 0.0)), blend.x);
    let lower = mix(vapour_hash(cell + vec2<f32>(0.0, 1.0)), vapour_hash(cell + 1.0), blend.x);
    return mix(upper, lower, blend.y);
}

fn drifting_bank(point: vec2<f32>) -> f32 {
    return vapour_noise(point) * 0.58 + vapour_noise(point * 2.08 + 17.4) * 0.27
        + vapour_noise(point * 4.22 - 6.0) * 0.15;
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let time = frame.seconds;
    let aspect = frame.size.x / max(1.0, frame.size.y);
    let p = uv * vec2<f32>(aspect, 1.0);
    let wind = WEATHER_WIND * time + WEATHER_GUST * sin(time * 0.22 + p.y * 1.6);
    let high = drifting_bank(p * vec2<f32>(2.6, 6.0) - vec2<f32>(wind * 0.13, time * 0.007));
    let low = drifting_bank(p * vec2<f32>(4.5, 12.5) - vec2<f32>(wind * 0.31, 3.0));
    let bank = smoothstep(0.34, 0.88, uv.y + (high - 0.5) * 0.38);
    let cloud = smoothstep(0.31, 0.78, high) * (1.0 - smoothstep(0.24, 1.04, uv.y));
    let thickness = select(0.075 + cloud * 0.48, 0.065 + bank * (0.25 + low * 0.56), LOW_FOG)
        * mix(0.88, 1.42, WEATHER_LOAD);
    let shadow = clamp(high * 0.45 + low * 0.55, 0.0, 1.0);
    let metal = mix(vec3<f32>(0.108, 0.139, 0.20), vec3<f32>(0.51, 0.60, 0.71), shadow);
    let mist = mix(vec3<f32>(0.27, 0.33, 0.39), vec3<f32>(0.71, 0.81, 0.85), shadow);
    return vec4<f32>(select(metal, mist, LOW_FOG), thickness);
}
