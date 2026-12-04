fn battery_box(p: vec2<f32>, half_size: vec2<f32>, radius: f32) -> f32 {
    let q = abs(p) - half_size + radius;
    return length(max(q, vec2<f32>(0.0))) + min(max(q.x, q.y), 0.0) - radius;
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    if frame.power.x < 0.0 { return vec4<f32>(0.0); }
    let size = 1.0 / max(vec2<f32>(fwidth(uv.x), fwidth(uv.y)), vec2<f32>(0.00001));
    let unit = max(1.0, min(size.x * 0.42, size.y * 0.69));
    let p = (uv - 0.5) * size / unit;
    let aa = 0.9 / unit;
    let body = battery_box(p + vec2<f32>(0.07, 0.0), vec2<f32>(0.84, 0.46), 0.18);
    let rim = 1.0 - smoothstep(0.027, 0.027 + aa, abs(body));
    let pin = 1.0 - smoothstep(0.0, aa, battery_box(p - vec2<f32>(0.88, 0.0), vec2<f32>(0.062, 0.21), 0.04));
    let cell = 1.0 - smoothstep(0.0, aa, battery_box(p + vec2<f32>(0.07, 0.0), vec2<f32>(0.70, 0.32), 0.12));
    let level = 1.0 - smoothstep(0.0, aa, p.x + 0.77 - 1.4 * frame.power.x);
    let charge = cell * level;
    let colour = select(vec3<f32>(0.39, 0.88, 0.72), vec3<f32>(0.99, 0.49, 0.52), frame.power.x < 0.20);
    let tint = select(colour, vec3<f32>(0.43, 0.77, 1.0), frame.power.y == 0.0);
    return vec4<f32>(mix(vec3<f32>(0.81, 0.87, 0.93), tint, charge), max(max(rim, pin) * 0.73, charge * 0.92));
}
