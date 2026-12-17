fn layer(uv: vec2<f32>) -> vec4<f32> {
    let extent = 1.0 / max(fwidth(uv), vec2<f32>(0.0001));
    let r = min(extent.x, extent.y) * 0.19;
    let p = (uv - 0.5) * extent;
    let distance = length(vec2<f32>(max(abs(p.x) - (extent.x * 0.46 - r), 0.0), p.y)) - r;
    let edge = 1.0 - smoothstep(-0.7, 0.7, distance);
    let level = clamp(frame.data.x, 0.0, 1.0);
    let front = mix(0.04, 0.96, level);
    let full = (1.0 - smoothstep(front - fwidth(uv.x), front + fwidth(uv.x), uv.x)) * step(0.001, level);
    let sheen = exp(-max(distance + r * 0.4 + p.y * 0.5, 0.0) * 0.32) * 0.12;
    let track = vec3<f32>(0.055, 0.085, 0.13);
    let fill = mix(vec3<f32>(0.17, 0.49, 0.79), vec3<f32>(0.53, 0.84, 0.98), uv.x);
    return vec4<f32>(mix(track, fill, full) + vec3<f32>(sheen), edge * mix(0.48, 0.93, full));
}
