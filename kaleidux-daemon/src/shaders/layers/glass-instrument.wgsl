fn layer(uv: vec2<f32>) -> vec4<f32> {
    let size = 1.0 / max(fwidth(uv), vec2<f32>(0.00001));
    let p = (uv - 0.5) * size;
    let unit = min(size.x, size.y);
    let radius = max(1.0, unit * 0.36);
    let d = length(p);
    let sample = instrument_value(uv);
    if sample.x < 0.0 { return vec4<f32>(0.0); }
    let glow = exp(-abs(d - radius) * 0.1);
    let outline = 1.0 - smoothstep(0.6, 2.0, abs(d - radius));
    let lens = 1.0 - smoothstep(radius * 0.77, radius + 1.0, d);
    let light = exp(-dot(p / radius + vec2<f32>(0.4, 0.55), p / radius + vec2<f32>(0.4, 0.55)) * 2.3);
    let lifted = 0.5 + 0.5 * sin(p.x / radius * 4.6 + p.y / radius * 3.5);
    let angle = fract(atan2(p.x, -p.y) / 6.2831853 + 1.0);
    let sweep = 1.0 - smoothstep(sample.x - 0.004, sample.x + 0.004, angle);
    let halo = glow * light * (0.12 + lifted * 0.12);
    let fill = outline * sweep;
    let film = lens * (0.08 + light * 0.20);
    let rgb = mix(vec3<f32>(0.071, 0.103, 0.176) * GLASS_TINT.rgb, sample.yzw, max(fill, halo));
    return vec4<f32>(rgb, clamp((film + halo) * GLASS_TINT.a + outline * 0.23 + fill * 0.67, 0.0, 1.0));
}
