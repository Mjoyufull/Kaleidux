//! Camera paths can be authored as timed poses or as independent key curves.
use super::vec;
use anima::{pkg::PackageFs, render::keytrack::KeyTrack};
use anyhow::{Result, ensure};
use glam::Vec3;
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub(super) struct Pose {
    pub eye: Vec3,
    pub center: Vec3,
    pub up: Vec3,
    pub zoom: f32,
    pub fov: Option<f32>,
}

impl Pose {
    fn from_point(point: &Value, base: Self) -> Self {
        Self {
            eye: vec(&point["eye"], vec(&point["origin"], base.eye)),
            center: vec(&point["center"], vec(&point["target"], base.center)),
            up: vec(&point["up"], base.up),
            zoom: point["zoom"]
                .as_f64()
                .map_or(base.zoom, |v| v.clamp(0.1, 10.0) as f32),
            fov: point["fov"]
                .as_f64()
                .map(|v| v.clamp(10.0, 150.0) as f32)
                .or(base.fov),
        }
    }
}

struct Point {
    pose: Pose,
    time: f32,
}

struct Curves {
    eye: Option<KeyTrack>,
    center: Option<KeyTrack>,
    up: Option<KeyTrack>,
    fov: Option<KeyTrack>,
    zoom: Option<KeyTrack>,
    base: Pose,
}

impl Curves {
    fn parse(path: &Value, base: Pose) -> Option<(Self, f32)> {
        let options = path.get("options")?;
        let track = |name: &str| {
            let value = path.get(name)?;
            let mut animation = if value.is_array() {
                json!({"c0":value})
            } else {
                Value::Object(value.as_object()?.clone())
            };
            animation["options"] = options.clone();
            KeyTrack::parse(&json!({"animation":animation}))
        };
        let curves = Self {
            eye: track("eye"),
            center: track("center"),
            up: track("up"),
            fov: track("fov"),
            zoom: track("zoom"),
            base,
        };
        let duration = [
            &curves.eye,
            &curves.center,
            &curves.up,
            &curves.fov,
            &curves.zoom,
        ]
        .into_iter()
        .flatten()
        .next()?
        .duration();
        Some((curves, duration))
    }

    fn sample(&mut self, time: f32) -> Pose {
        let eval = |track: &mut Option<KeyTrack>| {
            let track = track.as_mut()?;
            track.set_frame(time * track.fps);
            Some(Vec3::from_array(track.eval3()))
        };
        Pose {
            eye: eval(&mut self.eye).unwrap_or(self.base.eye),
            center: eval(&mut self.center).unwrap_or(self.base.center),
            up: eval(&mut self.up).unwrap_or(self.base.up),
            fov: eval(&mut self.fov).map(|v| v.x.clamp(10.0, 150.0)),
            zoom: eval(&mut self.zoom).map_or(self.base.zoom, |v| v.x.clamp(0.1, 10.0)),
        }
    }
}

enum Motion {
    Points(Vec<Point>),
    Curves(Box<Curves>),
}

struct Path {
    motion: Motion,
    duration: f32,
    mirror: bool,
    paused: bool,
}

impl Path {
    fn read(path: &Value, base: Pose) -> Result<Option<Self>> {
        if path["visible"] == false {
            return Ok(None);
        }
        if let Some((curves, duration)) = Curves::parse(path, base) {
            return Ok(Some(Self {
                motion: Motion::Curves(Box::new(curves)),
                duration: duration.clamp(0.01, 86400.0),
                mirror: path["options"]["mode"] == "mirror",
                paused: path["options"]["startpaused"] == true,
            }));
        }
        let Some(points) = path["points"].as_array().filter(|p| !p.is_empty()) else {
            return Ok(None);
        };
        ensure!(points.len() <= 8192, "Excessive camera path length");
        let segments = (points.len() - 1).max(1) as f64;
        let segment = path["duration"].as_f64().map_or(2.0, |d| d / segments);
        let mut time = 0.0;
        let mut frames = Vec::with_capacity(points.len());
        for point in points {
            frames.push(Point {
                pose: Pose::from_point(point, base),
                time,
            });
            time += point["duration"]
                .as_f64()
                .unwrap_or(segment)
                .clamp(0.01, 86400.0) as f32;
        }
        let duration = if frames.len() == 1 {
            time
        } else {
            frames.last().unwrap().time
        };
        Ok(Some(Self {
            motion: Motion::Points(frames),
            duration,
            mirror: false,
            paused: false,
        }))
    }

    fn sample(&mut self, time: f32) -> Pose {
        let time = if self.paused {
            0.0
        } else if self.mirror {
            self.duration - (time.rem_euclid(self.duration * 2.0) - self.duration).abs()
        } else {
            time.min(self.duration)
        };
        let points = match &mut self.motion {
            Motion::Curves(curves) => return curves.sample(time),
            Motion::Points(points) => points,
        };
        if points.len() == 1 {
            return points[0].pose;
        }
        let index = points.partition_point(|point| point.time < time).max(1);
        let a = &points[index - 1];
        let b = &points[index];
        let t = (time - a.time) / (b.time - a.time);
        Pose {
            eye: a.pose.eye.lerp(b.pose.eye, t),
            center: a.pose.center.lerp(b.pose.center, t),
            up: a.pose.up.lerp(b.pose.up, t),
            zoom: a.pose.zoom + (b.pose.zoom - a.pose.zoom) * t,
            fov: a.pose.fov.zip(b.pose.fov).map(|(a, b)| a + (b - a) * t),
        }
    }
}

enum Mode {
    Single,
    Sequential,
    Random,
}

pub(super) struct Queue {
    paths: Vec<Path>,
    mode: Mode,
    index: usize,
    elapsed: f32,
    seed: u32,
}

impl Queue {
    pub(super) fn load(pkg: &PackageFs, camera: &Value, initial: &Value) -> Result<Option<Self>> {
        let Some(asset) = camera.get("path") else {
            return Ok(None);
        };
        let doc = if let Some(file) = asset.as_str() {
            let Ok(data) = pkg.read_to_string(file) else {
                return Ok(None);
            };
            serde_json::from_str::<Value>(&data)?
        } else {
            asset.clone()
        };
        Self::parse(&doc, camera, initial)
    }

    fn parse(doc: &Value, camera: &Value, initial: &Value) -> Result<Option<Self>> {
        let base = Pose::from_point(
            initial,
            Pose {
                eye: Vec3::ZERO,
                center: Vec3::NEG_Z,
                up: Vec3::Y,
                zoom: 1.0,
                fov: None,
            },
        );
        let mut paths = Vec::new();
        let entries = doc["paths"]
            .as_array()
            .map_or(std::slice::from_ref(doc), Vec::as_slice);
        for path in entries {
            if let Some(path) = Path::read(path, base)? {
                paths.push(path);
            }
        }
        if paths.is_empty() {
            return Ok(None);
        }
        let mode = match camera["queuemode"].as_str() {
            Some(mode) if mode.eq_ignore_ascii_case("single") => Mode::Single,
            Some(mode) if mode.eq_ignore_ascii_case("sequential") => Mode::Sequential,
            _ => Mode::Random,
        };
        Ok(Some(Self {
            paths,
            mode,
            index: 0,
            elapsed: 0.0,
            seed: 1,
        }))
    }

    pub(super) fn advance(&mut self, delta: f32) -> Pose {
        if !self.paths[self.index].paused {
            self.elapsed += delta;
        }
        let duration = self.paths[self.index].duration;
        if self.elapsed > duration && !matches!(self.mode, Mode::Single) {
            self.elapsed -= duration;
            let count = self.paths.len();
            if count > 1 && matches!(self.mode, Mode::Random) {
                self.seed = self.seed.wrapping_mul(1664525).wrapping_add(1013904223);
                self.index = (self.index + 1 + (self.seed as usize % (count - 1))) % count;
            } else {
                self.index = (self.index + 1) % count;
            }
        }
        self.paths[self.index].sample(self.elapsed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn queued_paths_keep_overflow_and_skip_hidden_entries() {
        let doc = json!({"paths":[
            {"duration":1,"points":[{"eye":"0 0 1"},{"eye":"10 0 1"}]},
            {"visible":false,"points":[{"eye":"20 0 1"}]},
            {"options":{"fps":10,"length":10,"mode":"single"},
             "eye":{"c0":[{"frame":0,"value":30},{"frame":10,"value":40}]},
             "fov":[{"frame":0,"value":40},{"frame":10,"value":60}]}
        ]});
        let mut queue = Queue::parse(&doc, &json!({"queuemode":"sequential"}), &Value::Null)
            .unwrap()
            .unwrap();
        assert_eq!(queue.advance(0.5).eye.x, 5.0);
        let pose = queue.advance(1.0);
        assert_eq!(pose.eye.x, 35.0);
        assert_eq!(pose.fov, Some(50.0));
        assert_eq!(queue.advance(1.0).eye.x, 5.0);
    }
}
