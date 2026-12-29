//! Prepares bounded Workshop particle emitters for the GPU.

mod path;

use super::workshop::{number, vector};
use crate::renderer::layer_source::{PreparedLayer, prepare_particle_layer};
use anyhow::{Context, Result, ensure};
use image::RgbaImage;
use serde_json::Value;
use std::fmt::Write as _;

fn entry<'a>(preset: &'a Value, section: &str, name: &str) -> &'a Value {
    preset[section]
        .as_array()
        .and_then(|entries| entries.iter().find(|entry| entry["name"] == name))
        .unwrap_or(&Value::Null)
}

fn range(data: &Value, default: [f64; 2], limits: [f64; 2]) -> [f64; 2] {
    let from = number(&data["min"])
        .unwrap_or(default[0])
        .clamp(limits[0], limits[1]);
    let to = number(&data["max"])
        .unwrap_or(default[1])
        .clamp(from, limits[1]);
    [from, to]
}

fn particle_color(value: &Value, default: [f64; 3]) -> [f64; 3] {
    let value = value.get("value").unwrap_or(value);
    if let Some(hex) = value.as_str().and_then(|text| text.strip_prefix('#'))
        && hex.len() == 6
        && let Ok(rgb) = u32::from_str_radix(hex, 16)
    {
        return [16, 8, 0].map(|shift| f64::from((rgb >> shift) & 255) / 255.0);
    }
    let color = vector(value).unwrap_or(default);
    let scale = if color.iter().any(|value| *value > 1.0) {
        255.0
    } else {
        1.0
    };
    color.map(|value| (value / scale).clamp(0.0, 1.0))
}

pub(super) fn emitters(
    name: &str,
    preset: &Value,
    object: &Value,
    bitmap: Option<RgbaImage>,
    mask: &[[f64; 2]],
    path_layer: Option<&Value>,
    canvas: [f64; 2],
) -> Result<Vec<PreparedLayer>> {
    let emitters = preset["emitter"]
        .as_array()
        .context("Missing particle emitters")?;
    let mut force = None;
    let mut motion = None;
    for operator in preset["operator"].as_array().into_iter().flatten() {
        match operator["name"].as_str() {
            Some("forcepath") => force = Some(operator),
            Some("movement" | "movementpath") => {
                motion = Some(operator);
                break;
            }
            _ => {}
        }
    }
    let follows = motion.is_some_and(|operator| operator["name"] == "movementpath");
    let force = force.filter(|_| motion.is_some() && !follows);
    let uses_path = follows || force.is_some();
    let path = if uses_path || emitters.iter().any(|source| source["name"] == "layerpath") {
        path_layer.and_then(|layer| match path::Curve::load(layer, canvas) {
            Ok(curve) => Some(curve),
            Err(error) => {
                tracing::debug!("[WORKSHOP] Omitted particle path: {error:#}");
                None
            }
        })
    } else {
        None
    };
    let mut sources = emitters
        .iter()
        .filter(|source| {
            (matches!(source["name"].as_str(), Some("sphererandom" | "boxrandom"))
                || (source["name"] == "layerimage" && !mask.is_empty())
                || (source["name"] == "layerpath" && path.is_some()))
                && (number(&source["rate"]).unwrap_or(8.0) > 0.0
                    || number(&source["instantaneous"]).unwrap_or(0.0) >= 1.0)
        })
        .take(4)
        .peekable();
    let mut bitmap = bitmap;
    let mut layers = Vec::new();
    while let Some(source) = sources.next() {
        let texture = if sources.peek().is_none() {
            bitmap.take()
        } else {
            bitmap.clone()
        };
        let samples = if source["name"] == "layerimage" {
            mask
        } else {
            &[]
        };
        let curve = path
            .as_ref()
            .filter(|_| uses_path || source["name"] == "layerpath");
        layers.push(emitter(
            name, preset, source, object, texture, samples, canvas, curve, motion, force,
        )?);
    }
    ensure!(
        !layers.is_empty(),
        "Particle system has no supported emitters"
    );
    Ok(layers)
}

pub(super) fn mask_samples(bitmap: &RgbaImage) -> Vec<[f64; 2]> {
    let (width, height) = bitmap.dimensions();
    let stride = width.max(height).div_ceil(64).max(1);
    let mut points = Vec::new();
    for y in (0..height).step_by(stride as usize) {
        for x in (0..width).step_by(stride as usize) {
            if bitmap.get_pixel(x, y).0[3] >= 32 {
                points.push([
                    (f64::from(x) + 0.5) / f64::from(width),
                    (f64::from(y) + 0.5) / f64::from(height),
                ]);
            }
        }
    }
    let stride = points.len().div_ceil(256).max(1);
    points.into_iter().step_by(stride).collect()
}

fn emitter(
    name: &str,
    preset: &Value,
    source: &Value,
    object: &Value,
    bitmap: Option<RgbaImage>,
    mask: &[[f64; 2]],
    [width, height]: [f64; 2],
    curve: Option<&path::Curve>,
    motion: Option<&Value>,
    force: Option<&Value>,
) -> Result<PreparedLayer> {
    let rate = number(&source["rate"]).unwrap_or(8.0).clamp(0.0, 256.0);
    let delay = number(&source["delay"]).unwrap_or(0.0).clamp(0.0, 86400.0);
    let duration = number(&source["duration"])
        .unwrap_or(0.0)
        .clamp(0.0, 86400.0);
    let max_count = number(&preset["maxcount"])
        .unwrap_or(128.0)
        .clamp(0.0, 512.0) as u32;
    ensure!(max_count > 0, "Particle emitter has zero capacity");
    let [life0, life1] = range(
        entry(preset, "initializer", "lifetimerandom"),
        [1.2, 2.2],
        [0.1, 30.0],
    );
    let burst = number(&source["instantaneous"])
        .unwrap_or(0.0)
        .clamp(0.0, f64::from(max_count)) as u32;
    let count = (burst + (rate * life1).ceil() as u32).min(max_count);
    ensure!(count > 0, "Particle emitter cannot spawn particles");
    let interval = if rate > 0.0 { rate.recip() } else { 0.0 };
    let cycle = (f64::from(count) * interval).max(life1);
    let [size0, size1] = range(
        entry(preset, "initializer", "sizerandom"),
        [8.0, 22.0],
        [0.5, 256.0],
    );
    let radius0 = number(&source["distancemin"])
        .unwrap_or(0.0)
        .clamp(0.0, 4096.0);
    let radius1 = number(&source["distancemax"])
        .unwrap_or(40.0)
        .clamp(radius0, 4096.0);
    let box_emitter = source["name"] == "boxrandom";
    let [direction_x, direction_y] = vector(&source["directions"])
        .unwrap_or([1.0; 2])
        .map(|axis| axis.clamp(0.0, 32.0));
    let [sign_x, sign_y] = vector(&source["sign"])
        .unwrap_or([0.0; 2])
        .map(|axis| axis.clamp(-1.0, 1.0).trunc());
    let [box_x0, box_y0] = vector::<2>(&source["distancemin"])
        .unwrap_or([radius0; 2])
        .map(|value| value.clamp(0.0, 4096.0));
    let [box_x1, box_y1] = vector::<2>(&source["distancemax"])
        .unwrap_or([radius1; 2])
        .map(|value| value.clamp(0.0, 4096.0));
    let speed_min = number(&source["speedmin"])
        .unwrap_or(0.0)
        .clamp(-4096.0, 4096.0);
    let speed_max = number(&source["speedmax"])
        .unwrap_or(speed_min)
        .clamp(speed_min, 4096.0);
    let cone = number(&source["cone"]).unwrap_or(0.0).clamp(0.0, 1.0);
    let [x, y] = vector(&object["origin"]).unwrap_or([width * 0.5, height * 0.5]);
    let [ox, oy] = vector(&source["origin"]).unwrap_or([0.0; 2]);
    let velocity = entry(preset, "initializer", "velocityrandom");
    let [vx0, vy0] = vector(&velocity["min"]).unwrap_or([0.0; 2]);
    let [vx1, vy1] = vector(&velocity["max"]).unwrap_or([vx0, vy0]);
    let movement = motion.unwrap_or(&Value::Null);
    let moves = movement["name"] == "movement";
    let [gx, gy] = vector(&movement["gravity"]).unwrap_or([0.0; 2]);
    let color = entry(preset, "initializer", "colorrandom");
    let [r0, g0, b0] = particle_color(&color["min"], [1.0; 3]);
    let [r1, g1, b1] = particle_color(&color["max"], [r0, g0, b0]);
    let color_exponent = number(&color["exponent"]).unwrap_or(1.0).clamp(0.01, 32.0);
    let opacity = entry(preset, "initializer", "alpharandom");
    let alpha_defaults = if opacity.is_null() {
        [1.0; 2]
    } else {
        [0.0, 1.0]
    };
    let [a0, a1] = range(opacity, alpha_defaults, [0.0, 1.0]);
    let alpha_exponent = number(&opacity["exponent"])
        .unwrap_or(1.0)
        .clamp(0.01, 32.0);
    let [r, g, b] = particle_color(&object["color"], [1.0; 3]);
    let alpha = number(&object["alpha"]).unwrap_or(1.0).clamp(0.0, 1.0);
    let textured = bitmap.is_some();
    let texture = bitmap.unwrap_or_else(|| RgbaImage::from_pixel(1, 1, image::Rgba([255; 4])));
    let shader = include_str!("../shaders/layers/scene-particles.wgsl");
    let path = curve
        .map(|curve| curve.shader(source, movement, force))
        .transpose()?
        .unwrap_or_default();
    let mut spawn_points = String::new();
    for [x, y] in mask {
        write!(spawn_points, "vec2<f32>({x:.6}, {y:.6}),")?;
    }
    if mask.is_empty() {
        spawn_points.push_str("vec2<f32>(0.0, 0.0)");
    }
    let mask_size = mask.len().max(1);
    let has_mask = !mask.is_empty();
    let body = format!(
        "const PARTICLE_CANVAS: vec2<f32> = vec2<f32>({width:.6}, {height:.6});\n\
         const PARTICLE_ORIGIN: vec2<f32> = vec2<f32>({:.6}, {:.6});\n\
         const PARTICLE_COUNT: u32 = {count}u;\n\
         const PARTICLE_BURST: u32 = {burst}u;\n\
         const PARTICLE_INTERVAL: f32 = {interval:.8};\n\
         const PARTICLE_DELAY: f32 = {delay:.6};\n\
         const PARTICLE_DURATION: f32 = {duration:.6};\n\
         const PARTICLE_CYCLE: f32 = {cycle:.6};\n\
         const PARTICLE_LIFE: vec2<f32> = vec2<f32>({life0:.6}, {life1:.6});\n\
         const PARTICLE_SIZE: vec2<f32> = vec2<f32>({size0:.6}, {size1:.6});\n\
         const PARTICLE_RADIUS: vec2<f32> = vec2<f32>({radius0:.6}, {radius1:.6});\n\
         const PARTICLE_BOX: bool = {box_emitter};\n\
         const PARTICLE_DIRECTIONS: vec2<f32> = vec2<f32>({direction_x:.6}, {direction_y:.6});\n\
         const PARTICLE_SIGN: vec2<f32> = vec2<f32>({sign_x:.6}, {:.6});\n\
         const PARTICLE_BOX_MIN: vec2<f32> = vec2<f32>({box_x0:.6}, {box_y0:.6});\n\
         const PARTICLE_BOX_MAX: vec2<f32> = vec2<f32>({box_x1:.6}, {box_y1:.6});\n\
         const PARTICLE_CONE: f32 = {cone:.6};\n\
         const PARTICLE_RADIAL_SPEED: vec2<f32> = vec2<f32>({speed_min:.6}, {speed_max:.6});\n\
         const PARTICLE_MOVEMENT: bool = {moves};\n\
         const PARTICLE_COLOR_MIN: vec3<f32> = vec3<f32>({r0:.6}, {g0:.6}, {b0:.6});\n\
         const PARTICLE_COLOR_MAX: vec3<f32> = vec3<f32>({r1:.6}, {g1:.6}, {b1:.6});\n\
         const PARTICLE_COLOR_EXPONENT: f32 = {color_exponent:.6};\n\
         const PARTICLE_ALPHA_RANGE: vec2<f32> = vec2<f32>({a0:.6}, {a1:.6});\n\
         const PARTICLE_ALPHA_EXPONENT: f32 = {alpha_exponent:.6};\n\
         const PARTICLE_MASK: bool = {has_mask};\n\
         const PARTICLE_MASK_SIZE: u32 = {mask_size}u;\n\
         const PARTICLE_MASK_POINTS = array<vec2<f32>, {mask_size}>({spawn_points});\n\
         const PARTICLE_VELOCITY_MIN: vec2<f32> = vec2<f32>({vx0:.6}, {:.6});\n\
         const PARTICLE_VELOCITY_MAX: vec2<f32> = vec2<f32>({vx1:.6}, {:.6});\n\
         const PARTICLE_GRAVITY: vec2<f32> = vec2<f32>({gx:.6}, {:.6});\n\
         const PARTICLE_TINT: vec4<f32> = vec4<f32>({r:.6}, {g:.6}, {b:.6}, {alpha:.6});\n\
         const TEXTURED_PARTICLE: bool = {textured};\n{path}\n{shader}",
        x + ox,
        height - (y + oy),
        -sign_y,
        -vy0,
        -vy1,
        -gy
    );
    let body = if curve.is_some() {
        let path = include_str!("../shaders/layers/particle-path.wgsl");
        let body = body.replace("/* PATH_MOTION */", path);
        if force.is_some() {
            body.replace(
                "/* PATH_FORCE */",
                include_str!("../shaders/layers/particle-force.wgsl"),
            )
        } else {
            body
        }
    } else {
        body
    };
    prepare_particle_layer(name.to_owned(), texture, &body, count)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    #[test]
    fn authored_colors_accept_normalized_byte_and_hex_values() {
        let expected = [1.0, 128.0 / 255.0, 0.0];
        for value in [json!(expected), json!("255 128 0"), json!("#ff8000")] {
            assert_eq!(super::particle_color(&value, [0.0; 3]), expected);
        }
    }

    #[test]
    fn image_emitters_sample_only_opaque_parts_of_the_mask() {
        let mut mask = image::RgbaImage::new(16, 16);
        mask.put_pixel(7, 4, image::Rgba([255; 4]));
        mask.put_pixel(0, 0, image::Rgba([255, 255, 255, 1]));
        assert_eq!(super::mask_samples(&mask), vec![[7.5 / 16.0, 4.5 / 16.0]]);
    }

    #[test]
    fn path_emitters_require_a_dependency_and_compile_only_their_own_motion() {
        let preset = json!({
            "emitter": [
                {"name": "layerpath", "rate": 0, "instantaneous": 5, "placement": "sequential",
                 "sequencecount": 5, "sequenceend": "mirror"},
                {"name": "boxrandom", "rate": 1}
            ],
            "operator": [{"name": "movement"}, {"name": "movementpath"}]
        });
        let path = json!({"path": {"points": [
            {"position": "0 0 0"}, {"position": "40 40 0"}, {"position": "100 0 0"}
        ]}});
        let prepare = |path| {
            super::emitters(
                "particles",
                &preset,
                &json!({}),
                None,
                &[],
                path,
                [800.0, 600.0],
            )
            .unwrap()
        };
        let layers = prepare(Some(&path));
        assert_eq!(layers.len(), 2);
        assert_eq!(layers[0].particle_count, 5);
        assert_eq!(layers[1].particle_count, 3);
        assert_eq!(prepare(None).len(), 1);
    }
}
