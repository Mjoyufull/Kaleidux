// Sample source-aligned depth while the displacement stays in output space.
fn layer(uv: vec2<f32>) -> vec4<f32> {
    let rect = frame.content_rect;
    let local = (uv - rect.xy) / rect.zw;
    if any(local < vec2<f32>(0.0)) || any(local > vec2<f32>(1.0)) {
        return sample(uv);
    }
    let centre = vec2<f32>(0.5);
    let strength = CURSOR_STRENGTH * frame.cursor.z * smoothstep(0.72, 1.0, frame.progress);
    let shifted = centre + (local - centre) * (1.0 - 0.085 * strength);
    var depth = 1.0 - smoothstep(0.08, 0.7, length(local - centre));
    if USE_DEPTH {
        let cover = shifted * frame.content_uv.xy + (1.0 - frame.content_uv.xy) * vec2<f32>(0.5, frame.content_uv.w);
        let tiled = fract(shifted * frame.content_uv.xy);
        let depth_uv = select(cover, tiled, frame.content_uv.z > 0.5);
        let packed = textureSampleLevel(kld_depth, kld_sampler, depth_uv, 0.0).rg;
        depth = dot(packed, vec2<f32>(65280.0, 255.0)) / 65535.0;
    }
    let displacement = (frame.cursor.xy - centre) * ((depth - 0.5) * 0.14 * strength);
    let inset = 0.5 / (frame.size * rect.zw);
    return sample(rect.xy + clamp(shifted + displacement, inset, 1.0 - inset) * rect.zw);
}
