struct Vertex {
    @builtin(position) position: vec4<f32>,
    @location(0) uv: vec2<f32>,
}

@vertex
fn kld_vertex(@builtin(vertex_index) index: u32) -> Vertex {
    var result: Vertex;
    let uv = vec2<f32>(f32((index << 1u) & 2u), f32(index & 2u));
    result.position = vec4<f32>(uv * vec2<f32>(2.0, -2.0) + vec2<f32>(-1.0, 1.0), 0.0, 1.0);
    result.uv = uv;
    return result;
}

@fragment
fn kld_fragment(input: Vertex) -> @location(0) vec4<f32> {
    let c = layer(input.uv);
    return vec4<f32>(c.rgb, c.a * (1.0 - frame.timing.w));
}
