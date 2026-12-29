    // Birth order is independent of the random seed and recycled instance number.
    let ordinal = select(PARTICLE_BURST + u32(round(birth / max(PARTICLE_INTERVAL, 0.000001))),
        instance, in_burst);
    var fraction = pow(seed(id + 41u), PATH_EXPONENT);
    if PATH_SEQUENCE {
        var slot = ordinal % PATH_COUNT;
        if PATH_MIRROR && PATH_COUNT > 1u {
            let period = 2u * (PATH_COUNT - 1u);
            let step_index = ordinal % period;
            slot = min(step_index, period - step_index);
        }
        fraction = f32(slot) / f32(max(1u, PATH_COUNT - 1u));
    }
    let spawn = mix(PATH_SPAWN.x, PATH_SPAWN.y, fraction);
    var progress = spawn;
    var release = 0.0;
    if PATH_FOLLOW {
        let span = PATH_RANGE.y - PATH_RANGE.x;
        let speed = mix(PATH_SPEED.x, PATH_SPEED.y, seed(id + 61u));
        var travel = elapsed * speed / (PATH_LENGTH * max(abs(span), 0.00001));
        if PATH_TRAVEL == 1u {
            travel = elapsed * speed / (100.0 * max(abs(span), 0.00001));
        } else if PATH_TRAVEL == 2u {
            travel = elapsed / lifetime * PATH_LAPS;
        }
        var phase = travel;
        if PATH_EMITTER && abs(span) > 0.00001 {
            phase += clamp((spawn - PATH_RANGE.x) / span, 0.0, 1.0);
        }
        var distance = clamp(phase, 0.0, 1.0);
        if PATH_END == 2u || (PATH_END == 0u && PATH_CLOSED) {
            distance = fract(phase);
        } else if PATH_END == 3u {
            distance = 1.0 - abs(2.0 * fract(phase * 0.5) - 1.0);
        } else if PATH_END == 4u && phase > 1.0 {
            result.position = vec4<f32>(2.0, 2.0, 0.0, 1.0);
            result.opacity = 0.0;
            return result;
        } else if PATH_END == 5u {
            release = (phase - distance) * span * PATH_LENGTH;
        }
        progress = mix(PATH_RANGE.x, PATH_RANGE.y, distance);
    }
    var samples = PATH_POINTS;
    let location = progress * f32(PATH_LAST);
    let segment = min(u32(location), PATH_LAST - 1u);
    let a = samples[segment];
    let b = samples[segment + 1u];
    let tangent = (b - a) / max(length(b - a), 0.00001);
    let along_path = mix(a, b, location - f32(segment)) + tangent * release;
    if PATH_FOLLOW {
        position = along_path;
        if PATH_ADDITIVE {
            position += origin - PARTICLE_ORIGIN;
            position += mix(PARTICLE_VELOCITY_MIN, PARTICLE_VELOCITY_MAX,
                vec2<f32>(seed(id + 19u), seed(id + 23u))) * elapsed;
        }
    } else if PATH_EMITTER {
        position += along_path - origin;
        origin = along_path;
        if PARTICLE_MOVEMENT {
            let exit_speed = mix(PATH_EXIT_MIN, PATH_EXIT_MAX, vec2<f32>(seed(id + 67u), seed(id + 71u)));
            let launch = tangent * exit_speed.x + vec2<f32>(tangent.y, -tangent.x) * exit_speed.y;
            velocity += launch;
            position += launch * elapsed;
        }
    }
