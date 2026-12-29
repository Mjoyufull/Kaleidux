use anima::{pkg::PackageFs, render::scenescript::prop_vec3};
use anyhow::Result;
use glam::{Mat4, Vec3};
use serde_json::Value;
mod path;
use path::Queue;

pub(super) struct Camera {
    view: Mat4,
    projection: Mat4,
    pub(super) initial: Value,
    pub(super) canvas: [f32; 2],
    path: Option<Queue>,
    fov: Option<f32>,
    zoom: f32,
}

pub(super) fn vec(value: &Value, default: Vec3) -> Vec3 {
    Vec3::from_array(prop_vec3(
        value.get("value").unwrap_or(value),
        default.to_array(),
    ))
}

impl Camera {
    pub(super) fn matrix(&self) -> Mat4 {
        self.projection * self.view
    }

    pub(super) fn moving(&self) -> bool {
        self.path.is_some()
    }

    pub(super) fn play(&mut self, delta: f32) {
        let Some(path) = &mut self.path else { return };
        let pose = path.advance(delta);
        if let (Some(old), Some(fov)) = (self.fov, pose.fov) {
            let ratio = (old.to_radians() * 0.5).tan() / (fov.to_radians() * 0.5).tan();
            self.projection.x_axis *= ratio;
            self.projection.y_axis *= ratio;
            self.fov = Some(fov);
        }
        self.look(pose.eye, pose.center, pose.up, pose.zoom);
    }

    pub(super) fn read(scene: &Value, pkg: &PackageFs, camera: &Value) -> Result<Self> {
        let general = &scene["general"];
        let ortho = &general["orthogonalprojection"];
        let width = ortho["width"].as_f64().unwrap_or(1920.0).max(1.0) as f32;
        let height = ortho["height"].as_f64().unwrap_or(1080.0).max(1.0) as f32;
        let center = Vec3::new(width / 2.0, height / 2.0, 0.0);
        let zoom = camera["zoom"]
            .as_f64()
            .or_else(|| general["zoom"].as_f64())
            .unwrap_or(1.0)
            .clamp(0.1, 10.0) as f32;
        let fov = camera["fov"]
            .as_f64()
            .or_else(|| general["fov"].as_f64())
            .unwrap_or(50.0)
            .clamp(10.0, 150.0) as f32;
        let distance = height * 0.5 / (0.5 * fov.to_radians()).tan();
        let mut eye = vec(
            &camera["eye"],
            vec(&camera["origin"], center + Vec3::Z * distance),
        );
        let mut target = vec(&camera["target"], vec(&camera["center"], center));
        if !ortho.is_null()
            && camera["camera"].is_null()
            && eye == Vec3::ZERO
            && target == Vec3::NEG_Z
        {
            eye = center + Vec3::Z * distance;
            target = center;
        }
        let up = vec(&camera["up"], Vec3::Y).normalize_or_zero();
        let view = if (eye - target).cross(up).length_squared() > 1e-6 {
            glam::camera::rh::view::look_at_mat4(eye, target, up)
        } else {
            Mat4::from_translation(-center - Vec3::Z * distance)
        };
        let near = general["nearz"].as_f64().unwrap_or(0.01).max(0.001) as f32;
        let far = general["farz"]
            .as_f64()
            .unwrap_or(100000.0)
            .max(f64::from(near) + 1.0) as f32;
        let perspective = camera["perspective"] == true || ortho.is_null();
        let projection = if perspective {
            glam::camera::rh::proj::opengl::perspective(
                2.0 * ((fov.to_radians() * 0.5).tan() / zoom).atan(),
                width / height,
                near,
                far,
            )
        } else {
            let half = Vec3::new(width, height, 0.0) / (zoom * 2.0);
            glam::camera::rh::proj::opengl::orthographic(
                -half.x, half.x, -half.y, half.y, -far, far,
            )
        };
        let initial = serde_json::json!({"eye": eye.to_array(), "center": target.to_array(), "up": up.to_array(), "zoom": zoom});
        Ok(Self {
            view,
            projection,
            initial: initial.clone(),
            canvas: [width, height],
            zoom,
            path: Queue::load(pkg, camera, &initial)?,
            fov: perspective.then_some(fov),
        })
    }

    pub(super) fn update(&mut self, value: &Value) {
        let eye = vec(&value["eye"], Vec3::ZERO);
        let center = vec(&value["center"], Vec3::NEG_Z);
        let up = vec(&value["up"], Vec3::Y);
        let zoom = value["zoom"].as_f64().unwrap_or(1.0).clamp(0.1, 10.0) as f32;
        if self.path.is_none() {
            self.look(eye, center, up, zoom);
        }
    }

    fn look(&mut self, eye: Vec3, center: Vec3, up: Vec3, zoom: f32) {
        if (eye - center).cross(up).length_squared() > 1e-6 {
            self.view = glam::camera::rh::view::look_at_mat4(eye, center, up);
            self.projection.x_axis *= zoom / self.zoom;
            self.projection.y_axis *= zoom / self.zoom;
            self.zoom = zoom;
        }
    }
}
