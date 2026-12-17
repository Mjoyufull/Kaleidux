fn bolt_hash(n: f32) -> f32 {
    return fract(sin(n * 27.53 + 0.183) * 43758.545);
}

fn zigzag(y: f32, rate: f32, seed: f32) -> f32 {
    let step_id = floor(y * rate);
    let mix_at = fract(y * rate);
    return mix(bolt_hash(step_id + seed), bolt_hash(step_id + 1.0 + seed), mix_at) - 0.5;
}

fn lightning_path(y: f32, seed: f32) -> f32 {
    return y * (bolt_hash(seed + 0.58) - 0.5) * 0.31
        + zigzag(y, 8.0, seed) * 0.088 + zigzag(y, 33.0, seed + 61.0) * 0.026;
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let cycle = floor(frame.seconds / 16.0);
    let seed = cycle * 151.0 + 5.0;
    let time = frame.seconds % 16.0 - mix(1.4, 8.7, bolt_hash(seed + 1.0));
    if time < 0.0 || time > 0.8 {
        return vec4<f32>(0.0);
    }
    let peak = exp(-time * 19.0) + exp(-abs(time - 0.22) * 32.0) * 0.44;
    let centre = mix(0.19, 0.81, bolt_hash(seed));
    let path = centre + lightning_path(uv.y, seed);
    let x = abs(uv.x - path) * frame.size.x;
    let height = 1.0 - smoothstep(0.40, 0.86, uv.y);
    let core = (1.0 - smoothstep(0.5, 2.3, x)) * height;
    let halo = exp(-x * 0.074) * height;
    let branch_y = uv.y - 0.24;
    let branch_x = centre + lightning_path(0.24, seed)
        + branch_y * 0.52 + (lightning_path(branch_y, seed + 47.0) - lightning_path(0.0, seed + 47.0)) * 0.42;
    let branch = (1.0 - smoothstep(0.25, 1.55, abs(uv.x - branch_x) * frame.size.x))
        * smoothstep(0.0, 0.06, branch_y) * (1.0 - smoothstep(0.18, 0.38, branch_y));
    let cloud = exp(-length((uv - vec2<f32>(centre, 0.11)) * vec2<f32>(1.8, 1.1)) * 3.8);
    let alpha = peak * (0.16 * cloud + core * 0.63 + halo * 0.17 + branch * 0.42);
    return vec4<f32>(mix(vec3<f32>(0.51, 0.60, 0.86), vec3<f32>(0.94, 0.98, 1.0), max(core, branch)), min(alpha, 0.94));
}
