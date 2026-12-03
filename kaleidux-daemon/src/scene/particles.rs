//! Prepares the bounded GPU path for Workshop sphere emitters.

use super::workshop::{number, vector};
use crate::renderer::layer_source::{PreparedLayer, prepare_particle_layer};
use anyhow::{Context, Result, ensure};
use image::RgbaImage;
use serde_json::Value;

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

pub(super) fn emitter(
    name: &str,
    preset: &Value,
    object: &Value,
    bitmap: Option<RgbaImage>,
    [width, height]: [f64; 2],
) -> Result<PreparedLayer> {
    let emitters = preset["emitter"]
        .as_array()
        .context("Missing particle emitters")?;
    ensure!(
        emitters.len() == 1 && emitters[0]["name"] == "sphererandom",
        "Expected one sphere emitter"
    );
    let source = &emitters[0];
    let rate = number(&source["rate"]).unwrap_or(8.0).clamp(0.0, 256.0);
    ensure!(rate > 0.0, "Particle emitter has zero rate");
    let max_count = number(&preset["maxcount"])
        .unwrap_or(128.0)
        .clamp(0.0, 512.0) as u32;
    ensure!(max_count > 0, "Particle emitter has zero capacity");
    let [life0, life1] = range(
        entry(preset, "initializer", "lifetimerandom"),
        [1.2, 2.2],
        [0.1, 30.0],
    );
    let count = ((rate * life1).ceil() as u32).clamp(1, max_count);
    let cycle = (f64::from(count) / rate).max(life1);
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
    let [x, y] = vector(&object["origin"]).unwrap_or([width * 0.5, height * 0.5]);
    let [ox, oy] = vector(&source["origin"]).unwrap_or([0.0; 2]);
    let velocity = entry(preset, "initializer", "velocityrandom");
    let [vx0, vy0] = vector(&velocity["min"]).unwrap_or([-16.0, 10.0]);
    let [vx1, vy1] = vector(&velocity["max"]).unwrap_or([16.0, 42.0]);
    let [gx, gy] = vector(&entry(preset, "operator", "movement")["gravity"]).unwrap_or([0.0; 2]);
    let [r, g, b] = vector(&object["color"])
        .unwrap_or([1.0; 3])
        .map(|value| value.clamp(0.0, 1.0));
    let alpha = number(&object["alpha"]).unwrap_or(1.0).clamp(0.0, 1.0);
    let textured = bitmap.is_some();
    let texture = bitmap.unwrap_or_else(|| RgbaImage::from_pixel(1, 1, image::Rgba([255; 4])));
    let shader = include_str!("../shaders/layers/scene-particles.wgsl");
    let body = format!(
        "const PARTICLE_CANVAS: vec2<f32> = vec2<f32>({width:.6}, {height:.6});\n\
         const PARTICLE_ORIGIN: vec2<f32> = vec2<f32>({:.6}, {:.6});\n\
         const PARTICLE_RATE: f32 = {rate:.6};\n\
         const PARTICLE_CYCLE: f32 = {cycle:.6};\n\
         const PARTICLE_LIFE: vec2<f32> = vec2<f32>({life0:.6}, {life1:.6});\n\
         const PARTICLE_SIZE: vec2<f32> = vec2<f32>({size0:.6}, {size1:.6});\n\
         const PARTICLE_RADIUS: vec2<f32> = vec2<f32>({radius0:.6}, {radius1:.6});\n\
         const PARTICLE_VELOCITY_MIN: vec2<f32> = vec2<f32>({vx0:.6}, {:.6});\n\
         const PARTICLE_VELOCITY_MAX: vec2<f32> = vec2<f32>({vx1:.6}, {:.6});\n\
         const PARTICLE_GRAVITY: vec2<f32> = vec2<f32>({gx:.6}, {:.6});\n\
         const PARTICLE_TINT: vec4<f32> = vec4<f32>({r:.6}, {g:.6}, {b:.6}, {alpha:.6});\n\
         const TEXTURED_PARTICLE: bool = {textured};\n{shader}",
        x + ox,
        height - (y + oy),
        -vy0,
        -vy1,
        -gy
    );
    prepare_particle_layer(name.to_owned(), texture, &body, count)
}
