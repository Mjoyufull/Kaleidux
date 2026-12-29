//! Indexed model layers rendered in the helper's existing GLES context.

use anima::pkg::PackageFs;
use anima::render::{FrameInfo, scene::SceneRenderer};
use anyhow::{Context, Result, ensure};
use glam::{EulerRot, Mat4, Vec3};
use serde_json::{Map, Value};
use std::collections::BTreeMap;

mod camera;
mod material;
mod media;
mod mesh;
mod pointer;
mod scripts;
use camera::{Camera, vec};
use mesh::{Mesh, pipeline::Pipeline};

pub(super) struct Geometry {
    host: Option<scripts::Host>,
    camera: Camera,
    camera_zoom: Option<f64>,
    cameras: BTreeMap<i64, Camera>,
    active: Option<i64>,
    models: BTreeMap<i64, Model>,
    order: Vec<i64>,
    pipeline: Option<Pipeline>,
    materials: BTreeMap<String, Option<material::Material>>,
    root: std::path::PathBuf,
    textures: anima::render::we_effect::TextureCache,
}

struct Model {
    revision: u64,
    transform: Mat4,
    tint: [f32; 4],
    visible: bool,
    state: Value,
    flat: bool,
    meshes: Vec<Mesh>,
}

impl Model {
    fn load(value: &Value) -> Result<Self> {
        let shapes = value["shapes"].as_array().context("Model has no shapes")?;
        ensure!(shapes.len() <= 128, "Excessive Workshop shape count");
        let mut model = Self {
            revision: value["revision"].as_u64().unwrap_or_default(),
            transform: Mat4::IDENTITY,
            tint: [1.0; 4],
            visible: true,
            state: Value::Null,
            flat: false,
            meshes: shapes.iter().map(Mesh::read).collect::<Result<_>>()?,
        };
        model.update(value);
        Ok(model)
    }

    fn update(&mut self, value: &Value) {
        let angles = vec(&value["angles"], Vec3::ZERO) * std::f32::consts::PI / 180.0;
        let rotation = glam::Quat::from_euler(EulerRot::ZYX, angles.z, angles.y, angles.x);
        self.transform = Mat4::from_scale_rotation_translation(
            vec(&value["scale"], Vec3::ONE),
            rotation,
            vec(&value["origin"], Vec3::ZERO),
        );
        let color = vec(&value["color"], Vec3::ONE);
        self.tint = color
            .extend(value["alpha"].as_f64().unwrap_or(1.0) as f32)
            .to_array();
        self.visible = value["visible"] != false;
        self.state = serde_json::json!({"origin": value["origin"],"scale":value["scale"],"angles":value["angles"],
            "color":value["color"],"alpha":value["alpha"],"visible":value["visible"]});
    }
}

pub(super) fn prepare(
    pkg: &PackageFs,
    scene: &mut Value,
    project: Option<&Value>,
    storage: Option<&super::storage::Storage>,
) -> Result<Option<Geometry>> {
    let camera = Camera::read(scene, pkg, &scene["camera"])?;
    let mut cameras = BTreeMap::new();
    for (index, object) in scene["objects"]
        .as_array()
        .into_iter()
        .flatten()
        .enumerate()
    {
        if !object["camera"].is_null() {
            let id = object["id"].as_i64().unwrap_or(index as i64 + 1);
            cameras.insert(id, Camera::read(scene, pkg, object)?);
        }
    }
    let Some(objects) = scene["objects"].as_array_mut() else {
        return Ok(None);
    };
    let mut models = BTreeMap::new();
    let mut order = Vec::new();
    let active = objects
        .iter()
        .enumerate()
        .find(|(_, o)| !o["camera"].is_null() && o["visible"] != false)
        .map(|(index, o)| o["id"].as_i64().unwrap_or(index as i64 + 1));
    for (index, object) in objects.iter_mut().enumerate() {
        let id = object["id"].as_i64().unwrap_or(index as i64 + 1);
        let model = mesh::authored(pkg, object).and_then(|model| {
            if model.is_none() && !models.is_empty() {
                mesh::sprite(pkg, object)
            } else {
                Ok(model)
            }
        });
        let model = match model {
            Ok(model) => model,
            Err(error) => {
                eprintln!("[WORKSHOP] layer {id}: {error:#}");
                continue;
            }
        };
        if let Some(model) = model {
            order.push(id);
            models.insert(id, model);
        }
    }
    let host = scripts::Host::prepare(pkg, objects, &models, project, storage, &camera)?;
    if host.is_none() && models.is_empty() {
        return Ok(None);
    }
    for (index, object) in objects.iter_mut().enumerate() {
        let id = object["id"].as_i64().unwrap_or(index as i64 + 1);
        // A perspective camera's eye is a 3D position. Anima's 2D camera
        // interprets the same path as a canvas pan and moves the HUD away.
        if models.contains_key(&id)
            || (object["perspective"] == true && !object["camera"].is_null())
        {
            object["visible"] = Value::Bool(false);
        }
    }
    if host.is_some() {
        let id = (1..)
            .find(|id| objects.iter().all(|o| o["id"].as_i64() != Some(*id)))
            .context("Missing script bridge ID")?;
        objects.push(serde_json::json!({
            "id": id, "name": "__kld_bridge", "text": "", "size": "1 1",
            "visible": {"value":false, "script":include_str!("geometry/bridge.js")}
        }));
    }
    if host.is_some() && cameras.is_empty() {
        let zoom = scene["general"]["zoom"].as_f64().unwrap_or(1.0);
        scene["general"]["zoom"] = serde_json::json!({"user":"__kld_camera_zoom","value":zoom});
    }
    Ok(Some(Geometry {
        host,
        camera,
        camera_zoom: None,
        cameras,
        active,
        models,
        order,
        pipeline: None,
        materials: BTreeMap::new(),
        root: pkg.root().to_owned(),
        textures: anima::render::we_effect::TextureCache::new(),
    }))
}

impl Geometry {
    pub(super) fn uses_media(&self) -> bool {
        self.host.as_ref().is_some_and(scripts::Host::uses_media)
    }

    pub(super) fn animated(&self) -> bool {
        self.host.is_some()
            || self.active_camera().moving()
            || self
                .models
                .values()
                .any(|m| m.meshes.iter().any(Mesh::animated))
    }

    fn active_camera(&self) -> &Camera {
        self.active
            .and_then(|id| self.cameras.get(&id))
            .unwrap_or(&self.camera)
    }

    pub(super) fn apply_properties(&mut self, changed: &Map<String, Value>) {
        if let Some(host) = &mut self.host {
            host.apply_properties(changed);
        }
    }

    pub(super) fn update(
        &mut self,
        scene: &mut SceneRenderer,
        frame: &FrameInfo,
        storage: Option<&mut super::storage::Storage>,
    ) -> Result<()> {
        for model in self.models.values_mut() {
            for mesh in &mut model.meshes {
                mesh.advance(frame.time as f32);
            }
        }
        let active = self.active.and_then(|id| self.cameras.get_mut(&id));
        active.unwrap_or(&mut self.camera).play(frame.delta as f32);
        let Some(host) = &mut self.host else {
            return Ok(());
        };
        let Some(mut snapshot) = host.tick(scene, frame, &mut self.models) else {
            return Ok(());
        };
        if let Some(camera) = snapshot.get("__kld_camera") {
            self.camera.update(camera);
            let zoom = camera["zoom"].as_f64();
            if self.cameras.is_empty() && self.camera_zoom != zoom {
                scene.apply_property("__kld_camera_zoom", &camera["zoom"].to_string());
                self.camera_zoom = zoom;
            }
        }
        if let Some(active) = snapshot.get("__kld_active") {
            self.active = active.as_i64();
        }
        let order = snapshot
            .as_object_mut()
            .and_then(|map| map.remove("__kld_order"));
        let geometry = snapshot
            .as_object_mut()
            .and_then(|map| map.remove("__kld_geometry"));
        if let Some(storage) = storage
            && let Value::Object(keys) = snapshot
        {
            storage.merge_model(keys)?;
        }
        if let Some(values) = geometry.as_ref().and_then(Value::as_array) {
            self.update_models(values)?;
        }
        if let Some(ids) = order.as_ref().and_then(Value::as_array) {
            self.order
                .sort_by_key(|id| ids.iter().position(|v| v.as_i64() == Some(*id)));
        }
        Ok(())
    }

    fn update_models(&mut self, values: &[Value]) -> Result<()> {
        self.models
            .retain(|id, _| *id >= 0 || values.iter().any(|v| v["id"].as_i64() == Some(*id)));
        self.order.retain(|id| self.models.contains_key(id));
        for value in values {
            let id = value["id"].as_i64().context("Missing model ID")?;
            if let Some(model) = self.models.get_mut(&id)
                && Some(model.revision) == value["revision"].as_u64()
            {
                model.update(value);
            } else {
                if !self.models.contains_key(&id) {
                    self.order.push(id);
                }
                self.models.insert(id, Model::load(value)?);
            }
        }
        Ok(())
    }

    pub(super) fn render(&mut self, gl: &glow::Context, frame: &FrameInfo) -> Result<()> {
        if self.models.is_empty() {
            return Ok(());
        }
        if self.pipeline.is_none() {
            self.pipeline = Some(Pipeline::new(gl)?);
        }
        let projection = self.active_camera().matrix();
        self.textures.update_videos(gl, frame.paused);
        let pipeline = self.pipeline.as_mut().unwrap();
        pipeline.begin(gl, frame.width, frame.height);
        let mut assets = None;
        for model in self
            .order
            .iter()
            .filter_map(|id| self.models.get(id))
            .filter(|m| m.visible)
        {
            for mesh in &model.meshes {
                let material =
                    self.materials
                        .entry(mesh.material.clone())
                        .or_insert_with(|| {
                            let pkg = assets.get_or_insert_with(|| PackageFs::open(&self.root));
                            match pkg.as_ref().map_err(|e| anyhow::anyhow!("{e:#}")).and_then(
                                |pkg| {
                                    material::Material::load(
                                        gl,
                                        pkg,
                                        &mut self.textures,
                                        &mesh.material,
                                    )
                                },
                            ) {
                                Ok(material) => Some(material),
                                Err(error) => {
                                    eprintln!("[WORKSHOP] material {}: {error:#}", mesh.material);
                                    None
                                }
                            }
                        });
                if let Some(material) = material {
                    pipeline.draw(gl, mesh, material, projection, frame.time as f32, model);
                }
            }
        }
        pipeline.end(gl);
        Ok(())
    }

    pub(super) fn destroy(mut self, gl: &glow::Context) {
        self.textures.clear(gl);
        if let Some(pipeline) = self.pipeline {
            pipeline.destroy(gl);
        }
        for material in self.materials.into_values().flatten() {
            material.destroy(gl);
        }
    }
}
