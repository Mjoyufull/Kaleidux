use super::Model;
use anima::pkg::PackageFs;
use anyhow::{Context, Result, ensure};
use serde_json::Value;
mod mdl;
pub(super) mod pipeline;

/// A plain image after a mesh belongs in the same ordered draw list. Keep
/// effects, embedded videos, puppets and other complex layers in Anima.
pub(super) fn sprite(pkg: &PackageFs, object: &Value) -> Result<Option<Model>> {
    let Some(image) = object["image"].as_str() else {
        return Ok(None);
    };
    if !object["effects"].is_null()
        || !object["parent"].is_null()
        || !object["parallaxDepth"].is_null()
        || !object["animationlayers"].is_null()
        || object["perspective"] == true
        || object["colorBlendMode"].as_i64().unwrap_or(0) != 0
    {
        return Ok(None);
    }
    let size = super::vec(&object["size"], glam::Vec3::ZERO);
    if size.x <= 0.0 || size.y <= 0.0 {
        return Ok(None);
    }
    let material = if image.ends_with(".json") {
        let Ok(text) = pkg.read_to_string(image) else {
            return Ok(None);
        };
        let asset: Value = serde_json::from_str(&text)?;
        if !asset["puppet"].is_null() || asset["fullscreen"] == true {
            return Ok(None);
        }
        let Some(name) = asset["material"].as_str() else {
            return Ok(None);
        };
        let Ok(data) = pkg.read_to_string(name) else {
            return Ok(None);
        };
        let definition: Value = serde_json::from_str(&data)?;
        let pass = &definition["passes"][0];
        if pass["shader"] != "genericimage2"
            || !pass["usertextures"].is_null()
            || pass["combos"]["SPRITESHEET"] == 1
            || pass["blending"] == "additive"
        {
            return Ok(None);
        }
        let Some(texture) = pass["textures"][0].as_str() else {
            return Ok(None);
        };
        if pkg.video_file(texture).is_some() {
            return Ok(None);
        }
        texture.to_owned()
    } else {
        if pkg.video_file(image).is_some() {
            return Ok(None);
        }
        image.to_owned()
    };
    let x = size.x * 0.5;
    let y = size.y * 0.5;
    let mut model = Model::load(&serde_json::json!({"shapes":[]}))?;
    model.update(object);
    model.flat = true;
    model.meshes.push(Mesh {
        vertices: [
            (-x, -y, 0.0, 1.0),
            (x, -y, 1.0, 1.0),
            (x, y, 1.0, 0.0),
            (-x, y, 0.0, 0.0),
        ]
        .into_iter()
        .flat_map(|(x, y, u, v)| {
            [
                x, y, 0.0, 0.0, 0.0, 1.0, u, v, 0.0, 0.0, 1.0, 1.0, 1.0, 1.0, 1.0, 0.0, 0.0, 1.0,
            ]
        })
        .collect(),
        indices: vec![0, 1, 2, 0, 2, 3],
        material,
        animation: None,
    });
    Ok(Some(model))
}

pub(super) struct Mesh {
    vertices: Vec<f32>,
    indices: Vec<u32>,
    pub(super) material: String,
    animation: Option<Box<mdl::Animation>>,
}

pub(super) fn authored(pkg: &PackageFs, object: &Value) -> Result<Option<Model>> {
    let mut source = &object["model"];
    if source.is_null() && object["perspective"] == true {
        source = &object["image"];
    }
    if source.is_null() {
        return Ok(None);
    }
    let mut asset = Value::Null;
    if let Some(file) = source.as_str().filter(|s| s.ends_with(".json")) {
        let Ok(data) = pkg.read_to_string(file) else {
            return Ok(None);
        };
        asset = serde_json::from_str(&data)?;
        source = asset
            .get("mesh")
            .or_else(|| asset.get("puppet"))
            .unwrap_or(&asset);
    }
    if source["shapes"].is_array() {
        let mut model = Model::load(source)?;
        model.update(object);
        return Ok(Some(model));
    } else if let Some(path) = source.as_str().filter(|s| s.ends_with(".mdl")) {
        let Some(mesh) = mdl::load(pkg, path, object, &asset)? else {
            return Ok(None);
        };
        let mut model = Model::load(&serde_json::json!({"shapes":[]}))?;
        model.update(object);
        model.meshes.push(mesh);
        return Ok(Some(model));
    }
    Ok(None)
}

impl Mesh {
    pub(super) fn animated(&self) -> bool {
        self.animation.is_some()
    }

    pub(super) fn advance(&mut self, time: f32) {
        if let Some(animation) = &mut self.animation {
            animation.advance(&mut self.vertices, time);
        }
    }

    pub(super) fn read(shape: &Value) -> Result<Self> {
        let format = shape["vertexFormat"]
            .as_array()
            .context("Missing vertex format")?;
        ensure!(
            format.first().and_then(Value::as_str) == Some("position"),
            "Position must be first"
        );
        let mut stride = 0;
        let mut normal = None;
        let mut uv = None;
        let mut tangent = None;
        let mut uv_extra = None;
        let mut color = None;
        for field in format {
            stride += match field.as_str() {
                Some("position") => 3,
                Some("normal") => {
                    normal = Some(stride);
                    3
                }
                Some("tangent") => {
                    tangent = Some(stride);
                    4
                }
                Some("uv" | "uv4") => {
                    uv = Some(stride);
                    if field == "uv" {
                        2
                    } else {
                        uv_extra = Some(stride + 2);
                        4
                    }
                }
                Some("color") => {
                    color = Some(stride);
                    4
                }
                _ => anyhow::bail!("Unsupported model vertex field {field}"),
            };
        }
        let source = shape["vertexBuffer"]
            .as_array()
            .context("Missing vertex buffer")?;
        ensure!(
            source.len() % stride == 0 && source.len() <= 4_000_000,
            "Invalid model buffer length"
        );
        let count = source.len() / stride;
        let mut vertices = Vec::with_capacity(count * 18);
        for row in source.chunks_exact(stride) {
            let component = |i: usize| -> Result<f32> {
                let value = row[i].as_f64().context("Invalid vertex value")? as f32;
                ensure!(value.is_finite(), "Non-finite model vertex");
                Ok(value)
            };
            vertices.extend([component(0)?, component(1)?, component(2)?]);
            if let Some(i) = normal {
                vertices.extend([component(i)?, component(i + 1)?, component(i + 2)?]);
            } else {
                vertices.extend([0.0, 0.0, 1.0]);
            }
            if let Some(i) = uv {
                vertices.extend([component(i)?, component(i + 1)?]);
            } else {
                vertices.extend([0.0, 0.0]);
            }
            if let Some(i) = uv_extra {
                vertices.extend([component(i)?, component(i + 1)?]);
            } else {
                vertices.extend([0.0, 0.0]);
            }
            if let Some(i) = color {
                vertices.extend([
                    component(i)?,
                    component(i + 1)?,
                    component(i + 2)?,
                    component(i + 3)?,
                ]);
            } else {
                vertices.extend([1.0; 4]);
            }
            if let Some(i) = tangent {
                vertices.extend([
                    component(i)?,
                    component(i + 1)?,
                    component(i + 2)?,
                    component(i + 3)?,
                ]);
            } else {
                vertices.extend([1.0, 0.0, 0.0, 1.0]);
            }
        }
        let indices = if let Some(values) = shape["indexBuffer"].as_array() {
            ensure!(values.len() <= 3_000_000, "Excessive model index count");
            values
                .iter()
                .map(|v| {
                    v.as_u64()
                        .filter(|i| *i < count as u64)
                        .map(|i| i as u32)
                        .context("Model index out of range")
                })
                .collect::<Result<Vec<_>>>()?
        } else {
            (0..count as u32).collect()
        };
        ensure!(indices.len() % 3 == 0, "Incomplete model triangle");
        Ok(Self {
            vertices,
            indices,
            animation: None,
            material: shape["material"].as_str().unwrap_or_default().into(),
        })
    }
}
