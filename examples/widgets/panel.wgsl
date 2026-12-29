fn layer(uv: vec2<f32>) -> vec4<f32> {
    let shine = exp(-25.0 * uv.y) * (1.0 - 0.7 * uv.x);
    let rim = exp(-48.0 * (1.0 - uv.y));
    let glass = vec3<f32>(0.022, 0.038, 0.063) + (shine * 0.17 + rim * 0.1) * vec3<f32>(0.51, 0.76, 1.0);
    return vec4<f32>(glass, 0.84);
}
