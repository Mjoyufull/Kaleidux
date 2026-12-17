@fragment
fn kld_fragment(input: Vertex) -> @location(0) vec4<f32> {
    // A rotated grid keeps all four samples on different rows and columns.
    let dx = dpdx(input.uv);
    let dy = dpdy(input.uv);
    let a = layer(input.uv + dx * 0.125 + dy * 0.375);
    let b = layer(input.uv - dx * 0.375 + dy * 0.125);
    let c = layer(input.uv - dx * 0.125 - dy * 0.375);
    let d = layer(input.uv + dx * 0.375 - dy * 0.125);
    let alpha = a.a + b.a + c.a + d.a;
    let colour = (a.rgb * a.a + b.rgb * b.a + c.rgb * c.a + d.rgb * d.a)
        / max(alpha, 0.000001);
    return vec4<f32>(colour, alpha * 0.25 * (1.0 - frame.timing.w));
}
