fn luminance(rgb: vec3<f32>) -> f32 {
    return sqrt(max(0.0, dot(rgb, vec3<f32>(0.2126, 0.7152, 0.0722))));
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let pixel = 1.0 / frame.size;
    let center = sample(uv);
    let luma = luminance(center.rgb);
    let nw = luminance(sample(uv - pixel).rgb);
    let ne = luminance(sample(uv + pixel * vec2<f32>(1.0, -1.0)).rgb);
    let sw = luminance(sample(uv + pixel * vec2<f32>(-1.0, 1.0)).rgb);
    let se = luminance(sample(uv + pixel).rgb);
    let low = min(luma, min(min(nw, ne), min(sw, se)));
    let high = max(luma, max(max(nw, ne), max(sw, se)));
    if high - low < max(0.032, high * 0.15) {
        return center;
    }
    let direction = vec2<f32>((sw + se) - (nw + ne), (nw + sw) - (ne + se));
    let reduce = max(0.0078, (nw + ne + sw + se) * 0.03125);
    let span = clamp(direction / (min(abs(direction.x), abs(direction.y)) + reduce),
        vec2<f32>(-8.0), vec2<f32>(8.0)) * pixel;
    let a = (sample(uv - span / 6.0).rgb + sample(uv + span / 6.0).rgb) * 0.5;
    let b = a * 0.5 + (sample(uv - span * 0.5).rgb + sample(uv + span * 0.5).rgb) * 0.25;
    let luma_b = luminance(b);
    return vec4<f32>(select(b, a, luma_b < low || luma_b > high), center.a);
}
