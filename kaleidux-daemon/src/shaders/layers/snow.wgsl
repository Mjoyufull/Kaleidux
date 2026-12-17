fn snow_hash(p: vec2<f32>) -> f32 {
    let v = fract(p * vec2<f32>(0.1031, 0.11369));
    return fract((v.x + v.y) * (31.32 + dot(v, v.yx + 11.07)));
}

fn flake(pixel: vec2<f32>, time: f32, pitch: f32, speed: f32, radius: f32, wind: f32) -> f32 {
    let column = (pixel.x - pixel.y * wind) / pitch;
    let seed = snow_hash(vec2<f32>(floor(column), pitch));
    let fall = time * speed * mix(0.62, 1.42, seed) / pitch;
    let position = vec2<f32>(column, pixel.y / pitch - fall - seed);
    let chip = snow_hash(floor(position));
    let wobble = sin(time * mix(0.7, 2.45, chip) + seed * 29.0) * (0.044 + 0.043 * WEATHER_GUST);
    let flutter = sin(pixel.y * 0.025 + time * 1.2 + seed * 9.8) * WEATHER_GUST * 0.048;
    let origin = vec2<f32>(mix(0.27, 0.73, chip) + wobble + flutter,
        mix(0.20, 0.80, fract(chip * 17.8)));
    let local = (fract(position) - origin) * pitch;
    let size = radius * mix(0.52, 1.35, fract(chip * 9.1));
    let tilt = sin(time * 2.4 + chip * 14.9);
    let distance = length(vec2<f32>(local.x + local.y * tilt * 0.22, local.y * (0.72 + 0.22 * abs(tilt))));
    let light = 1.0 - smoothstep(size * 0.24, size, distance);
    let haze = (1.0 - smoothstep(size * 0.25, size * 1.67, distance)) * 0.17;
    return (light + haze) * mix(0.30, 0.95, chip);
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    let p = uv * frame.size;
    let time = frame.seconds;
    let wind = WEATHER_WIND * select(0.64, 1.38, BLIZZARD)
        + WEATHER_GUST * (0.16 * sin(time * 0.32 - uv.y * 2.1) + 0.12 * sin(time * 0.74));
    let p1 = flake(p, time, 31.0, 35.0, 1.5, wind * 0.7);
    let p2 = flake(p + vec2<f32>(39.0, 11.0), time, 51.0, 65.0, 2.6, wind);
    let p3 = flake(p + vec2<f32>(7.0, 70.0), time, 88.0, 112.0, 4.1, wind * 1.2);
    let p4 = flake(p + vec2<f32>(100.0, 14.0), time, 139.0, 167.0, 8.2, wind * 1.3);
    let gust = 1.0 + WEATHER_GUST * 0.43 * sin(time * 0.27 + uv.y * 5.3);
    let veil = (select(0.038, 0.19, BLIZZARD) + WEATHER_LOAD * 0.11) * gust;
    let buildup = clamp(WEATHER_LOAD * 0.65 + smoothstep(5.0, 90.0, time)
        * select(0.15, 0.36, BLIZZARD), 0.0, 1.0);
    var bank = 0.0;
    if SNOW_POOL {
        let ground = uv.x * 11.0 - WEATHER_WIND * 0.4;
        let low = mix(snow_hash(vec2<f32>(floor(ground), 6.0)),
            snow_hash(vec2<f32>(floor(ground) + 1.0, 6.0)), smoothstep(0.0, 1.0, fract(ground)));
        let powder = snow_hash(floor(p / 3.0)) * 0.002;
        let height = buildup * (0.005 + low * low * 0.062) + powder;
        let edge = (1.0 - uv.y) - height;
        bank = (1.0 - smoothstep(-0.008, 0.004, edge)) * buildup * (0.38 + low * 0.36);
    }
    let bright = p1 * 0.19 + p2 * 0.44 + p3 * 0.78 + p4 * 0.62 + bank;
    let alpha = min(0.94, veil + bright);
    let colour = mix(vec3<f32>(0.25, 0.33, 0.43), vec3<f32>(0.88, 0.95, 1.0),
        bright / max(0.01, alpha));
    return vec4<f32>(colour, alpha);
}
