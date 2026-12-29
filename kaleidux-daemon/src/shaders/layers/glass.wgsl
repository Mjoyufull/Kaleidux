// Rounded glass controls and a soft veil behind floating text.
fn rounded_box(point: vec2<f32>, half_size: vec2<f32>, radius: f32) -> f32 {
    let q = abs(point) - half_size + radius;
    return length(max(q, vec2<f32>(0.0))) + min(max(q.x, q.y), 0.0) - radius;
}

fn smooth_union(a: f32, b: f32, softness: f32) -> f32 {
    let h = max(softness - abs(a - b), 0.0) / softness;
    return min(a, b) - h * h * softness * 0.25;
}

fn stroke(point: vec2<f32>, a: vec2<f32>, b: vec2<f32>) -> f32 {
    let line = b - a;
    return length(point - a - line * clamp(dot(point - a, line) / dot(line, line), 0.0, 1.0));
}

fn icon(point: vec2<f32>, radius: f32) -> f32 {
    let p = point / max(radius, 1.0);
    let aa = 1.0 / max(radius, 1.0);
    if GLASS_ROLE == 8u || GLASS_ROLE == 9u {
        let top = vec2<f32>(p.x, abs(p.y));
        let repeat = min(stroke(top, vec2<f32>(-0.25, 0.18), vec2<f32>(0.24, 0.18)),
            stroke(top, vec2<f32>(0.24, 0.18), vec2<f32>(0.34, 0.06)));
        let shuffle = min(stroke(p, vec2<f32>(-0.33, -0.16), vec2<f32>(0.17, 0.16)),
            stroke(p, vec2<f32>(-0.33, 0.16), vec2<f32>(0.17, -0.16)));
        let q = vec2<f32>(p.x, abs(p.y) - 0.16);
        let arrows = min(stroke(q, vec2<f32>(0.13, -0.09), vec2<f32>(0.25, 0.0)),
            stroke(q, vec2<f32>(0.13, 0.09), vec2<f32>(0.25, 0.0)));
        let track = select(2.0, stroke(p, vec2<f32>(0.0, -0.08), vec2<f32>(0.0, 0.07)), REPEAT_TRACK);
        let distance = select(min(shuffle, arrows), min(repeat, track), GLASS_ROLE == 9u);
        return 1.0 - smoothstep(0.033 - aa * 0.4, 0.033 + aa, distance);
    }
    if GLASS_ROLE == 4u {
        let bars = rounded_box(vec2<f32>(abs(p.x) - 0.14, p.y), vec2<f32>(0.061, 0.245), 0.036);
        return 1.0 - smoothstep(-aa, aa, bars);
    }
    let direction = select(1.0, -1.0, GLASS_ROLE == 2u);
    let t = vec2<f32>(p.x * direction, p.y);
    let triangle = max(-t.x - 0.16, abs(t.y) + 0.63 * t.x - 0.14);
    var d = triangle;
    if GLASS_ROLE == 2u || GLASS_ROLE == 5u {
        d = min(d, stroke(t, vec2<f32>(0.35, -0.22), vec2<f32>(0.35, 0.22)) - 0.035);
    }
    return 1.0 - smoothstep(-aa, aa, d);
}

fn layer(uv: vec2<f32>) -> vec4<f32> {
    if GLASS_ROLE == 6u {
        let falloff = (uv - vec2<f32>(0.39, 0.48)) * vec2<f32>(1.18, 1.66);
        let haze = 1.0 - smoothstep(0.18, 0.83, length(falloff));
        let edges = min(uv, 1.0 - uv);
        let mask = smoothstep(0.0, 0.11, edges.x) * smoothstep(0.0, 0.24, edges.y);
        return vec4<f32>(vec3<f32>(0.006, 0.011, 0.024) * GLASS_TINT.rgb, haze * mask * 0.44 * GLASS_TINT.a);
    }
    let viewport = 1.0 / max(vec2<f32>(fwidth(uv.x), fwidth(uv.y)), vec2<f32>(0.00001));
    if GLASS_ROLE == 7u {
        let edge = min(uv.x, 1.0 - uv.x) * viewport.x;
        let progress = clamp(frame.data.x, 0.0, 1.0);
        let distance = abs(uv.y - 0.5) * viewport.y;
        let rail = smoothstep(0.0, 2.0, edge) * (1.0 - smoothstep(1.1, 2.5, distance));
        let fill = 1.0 - smoothstep(progress - 0.006, progress + 0.006, uv.x);
        let bead = 1.0 - smoothstep(2.5, 4.0, length((uv - vec2<f32>(progress, 0.5)) * viewport));
        return vec4<f32>(mix(vec3<f32>(0.66, 0.75, 0.83), vec3<f32>(0.78, 0.94, 1.0), max(fill, bead)),
            max(rail * mix(0.30, 0.90, fill), bead));
    }
    let half_size = max(viewport * 0.5 - 1.0, vec2<f32>(1.0));
    let p = (uv - 0.5) * viewport;
    let button = GLASS_ROLE >= 2u;
    let short_edge = min(half_size.x, half_size.y);
    let radius = min(short_edge, select(26.0, 38.0, button));
    var distance = rounded_box(p, half_size - vec2<f32>(1.0), radius * 0.86);
    if GLASS_ROLE == 0u {
        let body = rounded_box(p + vec2<f32>(0.0, -4.0), half_size - vec2<f32>(1.0, 5.0), radius);
        let contact = rounded_box(p - vec2<f32>(0.0, -half_size.y + 7.0),
            vec2<f32>(half_size.x * 0.31, 6.0), 5.0);
        distance = smooth_union(body, contact, 12.0);
    }
    let entry = frame.timing.w;
    let wave = sin(uv.x * 11.0 + uv.y * 7.0 + entry * 5.0)
        + 0.45 * sin(uv.x * 19.0 - uv.y * 8.0 - entry * 3.0);
    distance += wave * min(2.7, short_edge * 0.075) * (0.43 + entry);
    let upper = 1.0 - uv.y;
    // Keep the contour fixed. The lower edge catches a wider, uneven bloom
    // through the glass, while the top catches a narrow reflection.
    let cloud = exp(-pow(length((uv - vec2<f32>(0.25 + wave * 0.043, 0.38))
        * vec2<f32>(1.5, 2.2)), 2.0) * 1.6);
    let diffusion = clamp(uv.y * (0.64 + 0.22 * wave) + cloud * 0.27, 0.0, 1.0);
    let softness = 1.12 + min(short_edge * 0.12, 4.0) * diffusion;
    let mask = 1.0 - smoothstep(-softness, softness, distance);
    let bevel = exp(-max(-distance, 0.0) * mix(0.34, 0.15, diffusion));
    let rim = exp(-abs(distance + 1.2) * mix(0.66, 0.24, diffusion));
    let key = exp(-length((uv - vec2<f32>(0.22, 0.03)) * vec2<f32>(1.4, 3.5)) * 3.5);
    let bounce = pow(uv.y, 4.0) * (0.45 + uv.x * 0.55);
    let light = clamp(bevel * (0.18 + 0.27 * upper) + key * 0.28 + rim * (0.25 + 0.28 * upper), 0.0, 1.0);
    let tint = mix(vec3<f32>(0.018, 0.029, 0.055), vec3<f32>(0.066, 0.126, 0.182), upper);
    let material = (tint + bounce * vec3<f32>(0.045, 0.026, 0.069)) * GLASS_TINT.rgb;
    let glass = mix(material, vec3<f32>(0.75, 0.91, 1.0), light);
    let alpha = select(0.23 + cloud * 0.20, 0.10 + cloud * 0.18, button);
    var colour = vec4<f32>(glass, mask * min(0.98, alpha + rim * (0.14 + key * 0.15)) * GLASS_TINT.a);
    if button {
        let glint = (uv - vec2<f32>(0.28, 0.24)) * vec2<f32>(1.2, 1.8);
        let lens = exp(-dot(glint, glint) * 17.0);
        colour = mix(colour, vec4<f32>(0.72, 0.87, 0.98, 0.62 * mask * GLASS_TINT.a), lens * 0.59);
        let glyph = icon(p, short_edge * 1.85);
        let ink = select(vec3<f32>(0.95, 0.985, 1.0), vec3<f32>(1.0, 0.61, 0.78), GLASS_ACTIVE);
        colour = mix(colour, vec4<f32>(ink, 1.0), glyph * mask);
    }
    return colour;
}
