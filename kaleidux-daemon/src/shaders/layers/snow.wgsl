fn snow_hash(p: vec2<f32>) -> f32 {
    let v = fract(p * vec2<f32>(0.1031, 0.11369));
    return fract((v.x + v.y) * (31.32 + dot(v, v.yx + 11.07)));
}

fn flake(pixel: vec2<f32>, time: f32, pitch: f32, speed: f32, radius: f32, wind: f32) -> f32 {
    let cell_x = pixel.x / pitch;
    let seed = snow_hash(vec2<f32>(floor(cell_x), pitch));
    let drift = sin(time * (0.45 + seed * 0.3) + seed * 23.0) * (0.9 + 0.3 * radius);
    let position = vec2<f32>(pixel.x + pixel.y * wind + drift,
        pixel.y - time * speed * mix(0.72, 1.23, seed)) / pitch;
    let chip = snow_hash(floor(position));
    let origin = vec2<f32>(mix(0.25, 0.75, chip), mix(0.24, 0.76, fract(chip * 17.8)));
    let local = (fract(position) - origin) * pitch;
    let light = 1.0 - smoothstep(radius * 0.30, radius, length(local * vec2<f32>(1.0, 0.80)));
    return light * mix(0.27, 0.95, chip);
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let p = uv * frame.size;
    let time = frame.seconds;
    let wind = select(0.09, 0.64, BLIZZARD) + 0.06 * sin(time * 0.32);
    let p1 = flake(p, time, 31.0, 35.0, 1.5, wind * 0.7);
    let p2 = flake(p + vec2<f32>(39.0, 11.0), time, 51.0, 65.0, 2.6, wind);
    let p3 = flake(p + vec2<f32>(7.0, 70.0), time, 88.0, 112.0, 4.1, wind * 1.2);
    let p4 = flake(p + vec2<f32>(100.0, 14.0), time, 139.0, 167.0, 8.2, wind * 1.3);
    let gust = 0.82 + 0.18 * sin(time * 0.27 + uv.y * 5.3);
    let veil = select(0.038, 0.19, BLIZZARD) * gust;
    let bright = p1 * 0.16 + p2 * 0.39 + p3 * 0.78 + p4 * 0.62;
    let alpha = min(0.94, veil + bright);
    let colour = mix(vec3<f32>(0.25, 0.33, 0.43), vec3<f32>(0.88, 0.95, 1.0),
        bright / max(0.01, alpha));
    return vec4<f32>(colour, alpha);
}
