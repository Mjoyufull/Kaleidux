    // Reconstruct from birth so seeking and different refresh rates agree.
    // Limit the integration and search separately for large emitter bursts.
    let start = min(PATH_RANGE.x, PATH_RANGE.y) * f32(PATH_LAST);
    let end = max(PATH_RANGE.x, PATH_RANGE.y) * f32(PATH_LAST);
    let direction_sign = sign(PATH_RANGE.y - PATH_RANGE.x);
    let segments = min(64u, max(1u, u32(ceil(end - start))));
    let steps = min(16u, max(1u, u32(ceil(elapsed * 24.0))));
    let dt = elapsed / f32(steps);
    position = origin;
    for (var step = 0u; step < steps; step++) {
        var nearest = vec2<f32>(0.0);
        var heading = vec2<f32>(0.0);
        var best = 1e30;
        for (var i = 0u; i < segments; i++) {
            let s = mix(start, end, f32(i) / f32(segments));
            let t = mix(start, end, f32(i + 1u) / f32(segments));
            let lo = min(u32(s), PATH_LAST - 1u);
            let hi = min(u32(t), PATH_LAST - 1u);
            let p = mix(samples[lo], samples[lo + 1u], s - f32(lo));
            let q = mix(samples[hi], samples[hi + 1u], t - f32(hi));
            let delta = q - p;
            let length2 = max(dot(delta, delta), 0.000001);
            let to_path = p + delta * clamp(dot(position - p, delta) / length2, 0.0, 1.0) - position;
            let d = dot(to_path, to_path);
            if d < best {
                best = d;
                nearest = to_path;
                heading = delta * inverseSqrt(length2) * direction_sign;
            }
        }
        var acceleration = PARTICLE_GRAVITY;
        if PATH_FORCE.w == 0.0 || best <= PATH_FORCE.w * PATH_FORCE.w {
            acceleration += heading * PATH_FORCE.x + nearest * PATH_FORCE.y;
            velocity *= exp(-PATH_FORCE.z * dt);
        }
        position += velocity * dt + 0.5 * acceleration * dt * dt;
        velocity += acceleration * dt;
    }
