//! Bake an authored path once, so the particle shader travels in distance order.

use super::{number, vector};
use anyhow::{Context, Result, ensure};
use serde_json::Value;
use std::fmt::Write;

type Point = [f64; 2];

struct Knot {
    position: Point,
    incoming: Point,
    outgoing: Point,
}

pub(super) struct Curve {
    samples: Vec<Point>,
    length: f64,
    closed: bool,
}

impl Curve {
    pub(super) fn load(layer: &Value, [width, height]: Point) -> Result<Self> {
        let path = &layer["path"];
        let closed = path["closed"].as_bool().unwrap_or(false);
        let points = path["points"].as_array().context("Path has no points")?;
        ensure!(
            (2..=1024).contains(&points.len()),
            "Expected 2–1024 path points"
        );
        let [x, y] = vector(&layer["origin"]).unwrap_or([width / 2.0, height / 2.0]);
        let [sx, sy] = vector(&layer["scale"]).unwrap_or([1.0; 2]);
        let angle = vector::<3>(&layer["angles"]).map_or(0.0, |angles| angles[2]);
        let (sin, cos) = angle.to_radians().sin_cos();
        let transform = |[px, py]: Point| {
            let (dx, dy) = (px * sx, py * sy);
            [x + cos * dx - sin * dy, height - y - sin * dx - cos * dy]
        };
        let mut knots = Vec::with_capacity(points.len());
        for point in points {
            let [x, y] = vector(&point["position"]).context("Missing path position")?;
            let handle = |name: &str| {
                let [dx, dy] = vector(&point[name]).unwrap_or([0.0; 2]);
                transform([x + dx, y + dy])
            };
            knots.push(Knot {
                position: transform([x, y]),
                incoming: handle("incoming"),
                outgoing: handle("outgoing"),
            });
        }
        let segments = knots.len() - usize::from(!closed);
        let mut polyline = vec![(0.0, knots[0].position)];
        let mut length = 0.0;
        for i in 0..segments {
            let a = &knots[i];
            let b = &knots[(i + 1) % knots.len()];
            let steps = if a.outgoing == a.position && b.incoming == b.position {
                1
            } else {
                24
            };
            for step in 1..=steps {
                let t = f64::from(step) / f64::from(steps);
                let u = 1.0 - t;
                let next = [0, 1].map(|axis| {
                    u.powi(3) * a.position[axis]
                        + 3.0 * u * u * t * a.outgoing[axis]
                        + 3.0 * u * t * t * b.incoming[axis]
                        + t.powi(3) * b.position[axis]
                });
                let previous = polyline.last().unwrap().1;
                let distance = (next[0] - previous[0]).hypot(next[1] - previous[1]);
                if distance > 0.0001 {
                    length += distance;
                    polyline.push((length, next));
                }
            }
        }
        ensure!(length > 0.0, "Path has no length");
        let steps = if polyline.len() == 2 { 1 } else { 255 };
        let mut samples = Vec::with_capacity(steps + 1);
        let mut segment = 1;
        for index in 0..=steps {
            let distance = length * index as f64 / steps as f64;
            while segment + 1 < polyline.len() && polyline[segment].0 < distance {
                segment += 1;
            }
            let (start, a) = polyline[segment - 1];
            let (end, b) = polyline[segment];
            let t = (distance - start) / (end - start);
            samples.push([0, 1].map(|axis| a[axis] + (b[axis] - a[axis]) * t));
        }
        Ok(Self {
            samples,
            length,
            closed,
        })
    }

    pub(super) fn shader(
        &self,
        emitter: &Value,
        motion: &Value,
        force: Option<&Value>,
    ) -> Result<String> {
        let on_path = emitter["name"] == "layerpath";
        let sequential = matches!(emitter["placement"].as_str(), Some("sequential"))
            || emitter["placement"] == 1;
        let mirror = emitter["sequenceend"] == "mirror" || emitter["sequenceend"] == 1;
        let count = number(&emitter["sequencecount"])
            .unwrap_or(10.0)
            .clamp(1.0, 4096.0) as u32;
        let exponent = number(&emitter["exponent"])
            .unwrap_or(1.0)
            .clamp(0.01, 32.0);
        let [start, end] = bounds(emitter);
        let [from, to] = bounds(force.unwrap_or(motion));
        let [along, side] = vector(&emitter["speedmin"]).unwrap_or([0.0; 2]);
        let [along_max, side_max] = vector(&emitter["speedmax"]).unwrap_or([along, side]);
        let min_speed = number(&motion["speedmin"]).unwrap_or(1.0);
        let max_speed = number(&motion["speedmax"]).unwrap_or(min_speed);
        let laps = number(&motion["laps"]).unwrap_or(1.0).clamp(0.0, 1024.0);
        let travel = match motion["travel"].as_str() {
            Some("progress" | "progressspeed") => 1,
            Some("lifetime" | "overlifetime") => 2,
            _ => number(&motion["travel"]).unwrap_or(0.0).clamp(0.0, 2.0) as u32,
        };
        let behavior = match motion["endbehavior"].as_str() {
            Some("repeat") => 2,
            Some("mirror") => 3,
            Some("delete") => 4,
            Some("release") => 5,
            Some("stop") => 1,
            _ => number(&motion["endbehavior"])
                .unwrap_or(0.0)
                .clamp(0.0, 5.0) as u32,
        };
        let additive = motion["mode"] == "additive" || motion["mode"] == 1;
        let follows = motion["name"] == "movementpath";
        let size = self.samples.len();
        let field = if let Some(force) = force {
            let tangent = number(&force["tangentstrength"])
                .or_else(|| number(&force["tangent"]))
                .unwrap_or(0.0);
            let attraction = number(&force["attraction"]).unwrap_or(0.0);
            let damping = number(&force["damping"]).unwrap_or(0.0).max(0.0);
            let radius = number(&force["radius"]).unwrap_or(0.0).max(0.0);
            format!(
                "const PATH_FORCE = vec4<f32>({tangent:.6}, {attraction:.6}, {damping:.6}, {radius:.6});"
            )
        } else {
            String::new()
        };
        let mut points = String::new();
        for [x, y] in &self.samples {
            write!(points, "vec2<f32>({x:.6}, {y:.6}),")?;
        }
        Ok(format!(
            "const PATH_POINTS = array<vec2<f32>, {size}>({points});\n\
             const PATH_LAST: u32 = {}u;\n\
             const PATH_LENGTH: f32 = {:.6};\n\
             const PATH_CLOSED: bool = {};\n\
             const PATH_EMITTER: bool = {on_path};\n\
             const PATH_SEQUENCE: bool = {sequential};\n\
             const PATH_MIRROR: bool = {mirror};\n\
             const PATH_COUNT: u32 = {count}u;\n\
             const PATH_EXPONENT: f32 = {exponent:.6};\n\
             const PATH_SPAWN = vec2<f32>({start:.6}, {end:.6});\n\
             const PATH_EXIT_MIN = vec2<f32>({along:.6}, {side:.6});\n\
             const PATH_EXIT_MAX = vec2<f32>({along_max:.6}, {side_max:.6});\n\
             const PATH_FOLLOW: bool = {follows};\n\
             const PATH_ADDITIVE: bool = {additive};\n\
             const PATH_TRAVEL: u32 = {travel}u;\n\
             const PATH_END: u32 = {behavior}u;\n\
             const PATH_RANGE = vec2<f32>({from:.6}, {to:.6});\n\
             const PATH_SPEED = vec2<f32>({min_speed:.6}, {max_speed:.6});\n\
             const PATH_LAPS: f32 = {laps:.6};\n{field}",
            size - 1,
            self.length,
            self.closed
        ))
    }
}

fn bounds(value: &Value) -> Point {
    let start = number(&value["start"]).unwrap_or(0.0);
    let end = number(&value["end"]).unwrap_or(1.0);
    let factor = if start > 1.0 || end > 1.0 { 0.01 } else { 1.0 };
    [start, end].map(|n| (n * factor).clamp(0.0, 1.0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn arc_length_preserves_uneven_segments_and_layer_transforms() {
        let curve = Curve::load(
            &json!({
                "origin": "100 100 0", "scale": "2 1 1",
                "path": {"points": [
                    {"position": "0 0 0"}, {"position": "10 0 0"}, {"position": "100 0 0"}
                ]}
            }),
            [800.0, 600.0],
        )
        .unwrap();
        assert_eq!(curve.length, 200.0);
        assert_eq!(curve.samples[0], [100.0, 500.0]);
        assert_eq!(curve.samples[51], [140.0, 500.0]);
        assert_eq!(curve.samples[255], [300.0, 500.0]);
    }

    #[test]
    fn closed_curve_uses_both_handles_and_returns_to_start() {
        let curve = Curve::load(
            &json!({
                "path": {"closed": true, "points": [
                    {"position": "0 0 0", "outgoing": "0 100 0"},
                    {"position": "100 0 0", "incoming": "0 100 0"}
                ]}
            }),
            [800.0, 600.0],
        )
        .unwrap();
        assert!(curve.length > 290.0);
        assert_eq!(curve.samples.first(), curve.samples.last());
        assert!(curve.samples.iter().any(|point| point[1] < 230.0));
    }
}
