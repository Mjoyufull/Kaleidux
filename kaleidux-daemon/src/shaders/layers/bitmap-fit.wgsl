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
        let center = vec2<f32>(select(0.5, extent.x * 0.5, BITMAP_LEFT), 0.5);
        texture_uv = (uv - center) / extent + 0.5;
    } else if BITMAP_FIT == 2u {
        let extent = source * max(scale.x, scale.y) / viewport;
        texture_uv = (uv - 0.5) / extent + 0.5;
    }
    if any(texture_uv < vec2<f32>(0.0)) || any(texture_uv > vec2<f32>(1.0)) {
        return vec4<f32>(0.0);
    }
    var colour = textureSampleLevel(kld_bitmap, kld_bitmap_sampler, texture_uv, 0.0);
    if BITMAP_RADIUS > 0.0 {
        let radius = min(viewport.x, viewport.y) * BITMAP_RADIUS;
        let q = abs((uv - 0.5) * viewport) - viewport * 0.5 + radius;
        let distance = length(max(q, vec2<f32>(0.0))) + min(max(q.x, q.y), 0.0) - radius;
        colour.a *= 1.0 - smoothstep(-0.75, 0.75, distance);
    }
    return colour;
}
