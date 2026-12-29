// Each instance evaluates its own birth time and trajectory on the GPU.
@group(0) @binding(1) var sprite: texture_2d<f32>;
@group(0) @binding(2) var sprite_sampler: sampler;

struct ParticleVertex {
    @builtin(position) position: vec4<f32>,
    @location(0) uv: vec2<f32>,
    @location(1) opacity: f32,
    @location(2) color: vec3<f32>,
}

fn seed(n: u32) -> f32 {
    var bits = n * 747796405u + 2891336453u;
    bits = ((bits >> ((bits >> 28u) + 4u)) ^ bits) * 277803737u;
    return f32((bits ^ (bits >> 22u)) & 0x00ffffffu) / 16777216.0;
}

@vertex
fn kld_vertex(@builtin(vertex_index) vertex: u32, @builtin(instance_index) instance: u32) -> ParticleVertex {
    var corners = array<vec2<f32>, 6>(vec2<f32>(0, 0), vec2<f32>(0, 1), vec2<f32>(1, 0),
        vec2<f32>(1, 0), vec2<f32>(0, 1), vec2<f32>(1, 1));
    let uv = corners[vertex];
    let now = frame.seconds - PARTICLE_DELAY;
    var birth = 0.0;
    var cycle = 0.0;
    let starts_in_burst = instance < PARTICLE_BURST;
    let in_burst = starts_in_burst && now < PARTICLE_LIFE.y;
    if !in_burst && PARTICLE_INTERVAL > 0.0 {
        let lane = (PARTICLE_COUNT + instance - PARTICLE_BURST) % PARTICLE_COUNT;
        var first_birth = f32(lane) * PARTICLE_INTERVAL;
        if starts_in_burst && first_birth < PARTICLE_LIFE.y {
            first_birth += PARTICLE_CYCLE;
        }
        cycle = floor((now - first_birth) / PARTICLE_CYCLE);
        birth = first_birth + max(0.0, cycle) * PARTICLE_CYCLE;
    }
    let id = u32(max(0.0, cycle)) * 383u + instance * 97u + select(11u, 59u, in_burst);
    let elapsed = now - birth;
    let lifetime = mix(PARTICLE_LIFE.x, PARTICLE_LIFE.y, seed(id));
    var result: ParticleVertex;
    result.uv = uv;
    result.color = vec3<f32>(1.0);
    if elapsed < 0.0 || elapsed >= lifetime || (!in_burst && PARTICLE_INTERVAL == 0.0)
        || (PARTICLE_DURATION > 0.0 && birth >= PARTICLE_DURATION) {
        result.position = vec4<f32>(2.0, 2.0, 0.0, 1.0);
        result.opacity = 0.0;
        return result;
    }
    let radius = mix(PARTICLE_RADIUS.x, PARTICLE_RADIUS.y, sqrt(seed(id + 7u)));
    // The cone is authored along +X, with 0.5 describing a half-circle.
    let half_angle = acos(2.0 * PARTICLE_CONE - 1.0);
    let direction = (2.0 * seed(id + 13u) - 1.0) * half_angle;
    var radial = vec2<f32>(cos(direction), sin(direction));
    if !PARTICLE_BOX {
        radial = select(radial, abs(radial) * PARTICLE_SIGN, PARTICLE_SIGN != vec2<f32>(0.0));
    }
    var offset = radius * radial;
    if PARTICLE_BOX {
        let spread = mix(PARTICLE_BOX_MIN, PARTICLE_BOX_MAX, vec2(seed(id + 7u), seed(id + 13u)));
        offset = spread * vec2(select(-1.0, 1.0, seed(id + 31u) < 0.5),
            select(-1.0, 1.0, seed(id + 37u) < 0.5));
    }
    offset *= PARTICLE_DIRECTIONS;
    var velocity = vec2<f32>(0.0);
    if PARTICLE_MOVEMENT {
        velocity = mix(PARTICLE_VELOCITY_MIN, PARTICLE_VELOCITY_MAX, vec2<f32>(seed(id + 19u), seed(id + 23u)));
        if !PARTICLE_MASK {
            let heading = select(radial * PARTICLE_DIRECTIONS, offset, length(offset) > 0.0001);
            let speed = mix(PARTICLE_RADIAL_SPEED.x, PARTICLE_RADIAL_SPEED.y, seed(id + 43u));
            velocity += heading / max(length(heading), 0.0001) * speed;
        }
    }
    let size = mix(PARTICLE_SIZE.x, PARTICLE_SIZE.y, seed(id + 27u));
    var origin = PARTICLE_ORIGIN + offset;
    if PARTICLE_MASK {
        var points = PARTICLE_MASK_POINTS;
        let index = min(PARTICLE_MASK_SIZE - 1u, u32(seed(id + 41u) * f32(PARTICLE_MASK_SIZE)));
        origin = points[index];
    }
    var position = origin + velocity * elapsed + 0.5 * PARTICLE_GRAVITY * elapsed * elapsed;
    /* PATH_MOTION */
    /* PATH_FORCE */
    let point = (position + (uv - 0.5) * size) / PARTICLE_CANVAS;
    result.position = vec4<f32>(point.x * 2.0 - 1.0, 1.0 - point.y * 2.0, 0.0, 1.0);
    let life_progress = elapsed / lifetime;
    let opacity = mix(PARTICLE_ALPHA_RANGE.x, PARTICLE_ALPHA_RANGE.y, pow(seed(id + 47u), PARTICLE_ALPHA_EXPONENT));
    result.opacity = opacity * smoothstep(0.0, 0.12, life_progress) * (1.0 - smoothstep(0.58, 1.0, life_progress));
    result.color = mix(PARTICLE_COLOR_MIN, PARTICLE_COLOR_MAX, pow(seed(id + 53u), PARTICLE_COLOR_EXPONENT));
    return result;
}

@fragment
fn kld_fragment(input: ParticleVertex) -> @location(0) vec4<f32> {
    let art = textureSample(sprite, sprite_sampler, input.uv);
    let mask = select(1.0 - smoothstep(0.04, 0.5, distance(input.uv, vec2<f32>(0.5))), 1.0, TEXTURED_PARTICLE);
    return vec4<f32>(art.rgb * PARTICLE_TINT.rgb * input.color, art.a * PARTICLE_TINT.a * input.opacity * mask);
}
