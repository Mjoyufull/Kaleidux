// Fit the source to the morph viewport and optionally round its corners.
@group(0) @binding(1) var kld_bitmap: texture_2d<f32>;
@group(0) @binding(2) var kld_bitmap_sampler: sampler;

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let viewport = 1.0 / max(vec2<f32>(fwidth(uv.x), fwidth(uv.y)), vec2<f32>(0.00001));
    let source = vec2<f32>(textureDimensions(kld_bitmap));
    let scale = viewport / source;
    var texture_uv = uv;
    if BITMAP_FIT == 1u {
        let extent = source * min(scale.x, scale.y) / viewport;
        let align = f32(BITMAP_ALIGN) * 0.5;
        let center = vec2<f32>(extent.x * 0.5 + (1.0 - extent.x) * align, 0.5);
        texture_uv = (uv - center) / extent + 0.5;
    } else if BITMAP_FIT == 2u {
        let extent = source * max(scale.x, scale.y) / viewport;
        texture_uv = (uv - 0.5) / extent + 0.5;
    }
    let sweep_edge = max(fwidth(texture_uv.x), 0.002) * 1.5;
    if any(texture_uv < vec2<f32>(0.0)) || any(texture_uv > vec2<f32>(1.0)) {
        return vec4<f32>(0.0);
    }
    var colour = textureSampleLevel(kld_bitmap, kld_bitmap_sampler, texture_uv, 0.0);
    if BITMAP_SWEEP.a > 0.0 {
        let progress = clamp(frame.data.x, 0.0, 1.0);
        let fill = (1.0 - smoothstep(progress - sweep_edge, progress + sweep_edge, texture_uv.x))
            * smoothstep(0.0, sweep_edge, progress);
        colour = vec4<f32>(mix(colour.rgb, BITMAP_SWEEP.rgb, fill * BITMAP_SWEEP.a), colour.a);
    }
    if BITMAP_RADIUS > 0.0 {
        let radius = min(viewport.x, viewport.y) * BITMAP_RADIUS;
        let q = abs((uv - 0.5) * viewport) - viewport * 0.5 + radius;
        let distance = length(max(q, vec2<f32>(0.0))) + min(max(q.x, q.y), 0.0) - radius;
        colour.a *= 1.0 - smoothstep(-0.75, 0.75, distance);
    }
    return colour;
}
