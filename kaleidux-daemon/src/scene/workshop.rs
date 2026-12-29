//! Prepares Workshop images, labels and particle emitters in authored draw order.

use super::{
    MAX_SCENE_BYTES, package::Package, particles, properties, push_layer, read_local, texture,
};
use crate::renderer::layer_source::{PreparedLayer, prepare_bitmap_layer, prepare_scene_label};
use anyhow::{Context, Result};
use serde_json::Value;
use std::path::{Path, PathBuf};

const MAX_ASSET_BYTES: usize = 64 * 1024 * 1024;

enum Assets {
    Package(Package),
    Directory(PathBuf),
}

struct SpriteAsset {
    texture: String,
    size: Option<[f64; 2]>,
    additive: bool,
}

impl Assets {
    fn asset(&self, path: &str) -> Option<PathBuf> {
        let Self::Directory(root) = self else {
            return None;
        };
        let path = root.join(path.replace('\\', "/")).canonicalize().ok()?;
        (path.starts_with(root) && path.is_file()).then_some(path)
    }

    fn has(&self, path: &str) -> bool {
        match self {
            Self::Package(package) => package.has(path),
            Self::Directory(_) => self.asset(path).is_some(),
        }
    }

    fn read(&mut self, path: &str, limit: usize) -> Result<Vec<u8>> {
        match self {
            Self::Package(package) => package.read(path, limit),
            Self::Directory(_) => {
                let path = self
                    .asset(path)
                    .context("Scene asset is outside the project or absent")?;
                read_local(&path, limit as u64)
            }
        }
    }

    fn json(&mut self, path: &str) -> Result<Value> {
        Ok(serde_json::from_slice(
            &self.read(path, MAX_SCENE_BYTES as usize)?,
        )?)
    }
}

pub(super) fn load(path: &Path, overrides: properties::Properties) -> Result<Vec<PreparedLayer>> {
    let root = path
        .parent()
        .context("Scene has no project directory")?
        .canonicalize()?;
    let (mut assets, scene) = if path.extension().is_some_and(|ext| ext == "pkg") {
        let mut package = Package::open(path)?;
        let scene = package.json("scene.json")?;
        (Assets::Package(package), scene)
    } else {
        let scene = serde_json::from_slice(&read_local(path, MAX_SCENE_BYTES)?)?;
        (Assets::Directory(root.clone()), scene)
    };
    let project = match read_local(&root.join("project.json"), MAX_SCENE_BYTES) {
        Ok(bytes) => serde_json::from_slice(&bytes).context("Invalid Workshop project metadata")?,
        Err(error)
            if error
                .downcast_ref::<std::io::Error>()
                .is_some_and(|error| error.kind() == std::io::ErrorKind::NotFound) =>
        {
            if assets.has("project.json") {
                assets.json("project.json")?
            } else {
                Value::Null
            }
        }
        Err(error) => return Err(error.context("Cannot read Workshop project metadata")),
    };
    let values = properties::resolve_project(&project, overrides)?;
    let projection = &scene["general"]["orthogonalprojection"];
    let canvas = [
        dimension(&projection["width"], 1920.0),
        dimension(&projection["height"], 1080.0),
    ];
    let objects = scene["objects"]
        .as_array()
        .context("Scene needs an object list")?;
    let mut layers = Vec::new();
    let mut unsupported = 0;
    let mut failed = 0;
    let mut first_error = None;
    for object in objects {
        if !properties::visible(&object["visible"], &values) {
            continue;
        }
        let object = resolve_object(object, &values);
        match load_object(&mut assets, &object, objects, &values, canvas) {
            Ok(object_layers) => {
                if object_layers.is_empty() {
                    unsupported += 1;
                }
                for layer in object_layers {
                    if let Err(error) = push_layer(&mut layers, layer) {
                        first_error.get_or_insert(error);
                        failed += 1;
                    }
                }
            }
            Err(error) => {
                first_error.get_or_insert(error);
                failed += 1;
            }
        }
    }
    if layers.is_empty() {
        return Err(first_error
            .unwrap_or_else(|| anyhow::anyhow!("Scene has no supported visible objects")));
    }
    tracing::info!(
        "[WORKSHOP] layers={} skipped={} failed={}",
        layers.len(),
        unsupported,
        failed
    );
    if let Some(error) = first_error {
        tracing::debug!("[WORKSHOP] First omitted scene object: {error:#}");
    }
    Ok(layers)
}

fn resolve_object(object: &Value, values: &properties::Properties) -> Value {
    let mut object = object.clone();
    if let Some(fields) = object.as_object_mut() {
        for (name, value) in fields {
            if matches!(
                name.as_str(),
                "origin"
                    | "size"
                    | "scale"
                    | "angles"
                    | "alpha"
                    | "color"
                    | "text"
                    | "parallaxDepth"
                    | "colorBlendMode"
            ) {
                *value = properties::resolve(value, values).clone();
            }
        }
    }
    object
}

fn load_object(
    assets: &mut Assets,
    object: &Value,
    objects: &[Value],
    properties: &properties::Properties,
    canvas: [f64; 2],
) -> Result<Vec<PreparedLayer>> {
    let alpha = number(&object["alpha"]).unwrap_or(1.0).clamp(0.0, 1.0);
    if alpha == 0.0 {
        return Ok(Vec::new());
    }
    if let Some(preset) = field(&object["particle"]).as_str() {
        let recipe = assets.json(preset)?;
        let (sprite, additive) = if let Some(material) = recipe["material"].as_str() {
            let asset = resolve_sprite(assets, material)?;
            let bitmap = texture::decode(&assets.read(&asset.texture, MAX_ASSET_BYTES)?)?;
            (Some(bitmap), asset.additive)
        } else {
            (None, is_additive(&recipe["blending"]))
        };
        let mask = match emitter_mask(assets, &recipe, object, objects, properties, canvas) {
            Ok(mask) => mask,
            Err(error) => {
                tracing::debug!("[WORKSHOP] Omitted image emitter mask: {error:#}");
                Vec::new()
            }
        };
        let path = dependency(object, objects, "path").map(|path| resolve_object(path, properties));
        let mut layers = particles::emitters(
            preset,
            &recipe,
            object,
            sprite,
            &mask,
            path.as_ref(),
            canvas,
        )?;
        for layer in &mut layers {
            layer.additive = additive || object_additive(object);
        }
        return Ok(layers);
    }
    if let Some(text) = field(&object["text"])
        .as_str()
        .filter(|text| !text.is_empty())
    {
        let [width, height] = canvas;
        let [x, y] = vector(&object["origin"]).unwrap_or([width * 0.5, height * 0.5]);
        let [w, h] = vector(&object["size"]).unwrap_or([width * 0.65, height * 0.1]);
        let left = ((x - w * 0.5) / width).clamp(0.0, 1.0);
        let top = ((height - y - h * 0.5) / height).clamp(0.0, 1.0);
        let rect = [
            left,
            top,
            (w / width).clamp(0.0, 1.0 - left),
            (h / height).clamp(0.0, 1.0 - top),
        ];
        if rect[2] <= 0.0 || rect[3] <= 0.0 {
            return Ok(Vec::new());
        }
        let [r, g, b] = vector(&object["color"])
            .unwrap_or([1.0; 3])
            .map(|value| (value.clamp(0.0, 1.0) * 255.0).round() as u8);
        let a = (alpha * 255.0).round() as u8;
        let colour = format!("#{r:02x}{g:02x}{b:02x}{a:02x}");
        let font = field(&object["font"])
            .as_str()
            .filter(|font| !font.contains(['/', '\\']))
            .unwrap_or("Sans 32");
        return prepare_scene_label(text, font, &colour, rect.map(|value| value as f32))
            .map(|layer| vec![layer]);
    }
    let Some(source) = field(&object["image"]).as_str() else {
        return Ok(Vec::new());
    };
    let asset = resolve_sprite(assets, source)?;
    let bytes = assets.read(&asset.texture, MAX_ASSET_BYTES)?;
    let texture = texture::read(&bytes)
        .with_context(|| format!("Unsupported scene texture {:?}", asset.texture))?;
    let layer = match texture {
        texture::SceneTexture::Image(image) => sprite(asset, image, object, canvas, alpha)?,
        texture::SceneTexture::Video {
            payload,
            size: [width, height],
        } => {
            let clip = crate::renderer::layer_shadertoy::video::load_embedded(
                &payload,
                crate::renderer::layer_source::MAX_LAYER_TEXTURE_BYTES,
            )?;
            let mut asset = asset;
            asset
                .size
                .get_or_insert([f64::from(width), f64::from(height)]);
            let mut layer = sprite(asset, image::RgbaImage::new(1, 1), object, canvas, alpha)?;
            if let Some(layer) = &mut layer {
                layer.assets[0] = None;
                layer.video = Some(clip);
            }
            layer
        }
    };
    Ok(layer.into_iter().collect())
}

fn dependency<'a>(object: &Value, objects: &'a [Value], kind: &str) -> Option<&'a Value> {
    let id = object["dependencies"]
        .as_array()?
        .iter()
        .find(|dependency| dependency["type"] == kind)
        .and_then(|dependency| number(&dependency["id"]))?;
    objects
        .iter()
        .find(|object| number(&object["id"]) == Some(id))
}

fn emitter_mask(
    assets: &mut Assets,
    recipe: &Value,
    object: &Value,
    objects: &[Value],
    values: &properties::Properties,
    [width, height]: [f64; 2],
) -> Result<Vec<[f64; 2]>> {
    if !recipe["emitter"].as_array().is_some_and(|emitters| {
        emitters
            .iter()
            .any(|emitter| emitter["name"] == "layerimage")
    }) {
        return Ok(Vec::new());
    }
    let mask = dependency(object, objects, "emitterimage")
        .context("Image emitter mask layer is missing")?;
    let mask = resolve_object(mask, values);
    let image = field(&mask["image"])
        .as_str()
        .context("Image emitter mask needs a texture")?;
    let asset = resolve_sprite(assets, image)?;
    let bitmap = texture::decode(&assets.read(&asset.texture, MAX_ASSET_BYTES)?)?;
    let [x, y] = vector(&mask["origin"]).unwrap_or([width * 0.5, height * 0.5]);
    let [w, h] = vector(&mask["size"])
        .or(asset.size)
        .unwrap_or([f64::from(bitmap.width()), f64::from(bitmap.height())]);
    let [sx, sy] = vector(&mask["scale"]).unwrap_or([1.0, 1.0]);
    let angle = vector::<3>(&mask["angles"]).map_or(0.0, |angles| angles[2]);
    let (sin, cos) = (-angle.to_radians()).sin_cos();
    Ok(particles::mask_samples(&bitmap)
        .into_iter()
        .map(|[u, v]| {
            let (dx, dy) = ((u - 0.5) * w * sx, (v - 0.5) * h * sy);
            [x + cos * dx - sin * dy, height - y + sin * dx + cos * dy]
        })
        .collect())
}

fn resolve_sprite(assets: &mut Assets, source: &str) -> Result<SpriteAsset> {
    let (source, size, additive) = if source.to_ascii_lowercase().ends_with(".json") {
        let model = assets.json(source)?;
        let size =
            number(&model["width"]).map(|width| [width, number(&model["height"]).unwrap_or(width)]);
        let material = if let Some(path) = model["material"].as_str() {
            assets.json(path)?
        } else {
            model
        };
        let first = &material["passes"][0];
        let texture = first["textures"][0]
            .as_str()
            .context("Scene material needs a base texture")?
            .to_owned();
        (texture, size, is_additive(&first["blending"]))
    } else {
        (source.to_owned(), None, false)
    };
    let texture = [
        source.clone(),
        format!("{source}.tex"),
        format!("materials/{source}.tex"),
        format!("materials/{source}"),
    ]
    .into_iter()
    .find(|path| assets.has(path))
    .with_context(|| format!("Scene texture {source:?} was not found"))?;
    Ok(SpriteAsset {
        texture,
        size,
        additive,
    })
}

fn is_additive(blending: &Value) -> bool {
    field(blending)
        .as_str()
        .is_some_and(|mode| mode.eq_ignore_ascii_case("additive"))
}

fn object_additive(object: &Value) -> bool {
    number(&object["colorBlendMode"]) == Some(31.0) || is_additive(&object["blending"])
}

fn sprite(
    asset: SpriteAsset,
    bitmap: image::RgbaImage,
    object: &Value,
    [canvas_w, canvas_h]: [f64; 2],
    alpha: f64,
) -> Result<Option<PreparedLayer>> {
    let [x, y] = vector(&object["origin"]).unwrap_or([canvas_w * 0.5, canvas_h * 0.5]);
    let y = canvas_h - y;
    let [w, h] = vector(&object["size"])
        .or(asset.size)
        .unwrap_or([f64::from(bitmap.width()), f64::from(bitmap.height())]);
    let [sx, sy] = vector(&object["scale"]).unwrap_or([1.0, 1.0]);
    let (w, h) = (w * sx, h * sy);
    if w.abs() < 0.0001 || h.abs() < 0.0001 {
        return Ok(None);
    }
    let angle = vector::<3>(&object["angles"]).map_or(0.0, |angles| angles[2]);
    let (sin, cos) = (-angle.to_radians()).sin_cos();
    let [parallax_x, parallax_y] = vector(&object["parallaxDepth"]).unwrap_or([0.0; 2]);
    let travel = [parallax_x, parallax_y].map(|axis| axis.clamp(-4.0, 4.0) * 0.034);
    let [travel_x, travel_y] = [travel[0] * canvas_w, travel[1] * canvas_h];
    let ex = (w * cos).abs() * 0.5 + (h * sin).abs() * 0.5 + travel_x.abs();
    let ey = (w * sin).abs() * 0.5 + (h * cos).abs() * 0.5 + travel_y.abs();
    let left = (x - ex).clamp(0.0, canvas_w);
    let right = (x + ex).clamp(0.0, canvas_w);
    let top = (y - ey).clamp(0.0, canvas_h);
    let bottom = (y + ey).clamp(0.0, canvas_h);
    let (clip_w, clip_h) = (right - left, bottom - top);
    if clip_w <= 0.0 || clip_h <= 0.0 {
        return Ok(None);
    }
    let rect = [
        left / canvas_w,
        top / canvas_h,
        clip_w / canvas_w,
        clip_h / canvas_h,
    ]
    .map(|v| v as f32);
    let [r, g, b] = vector(&object["color"])
        .unwrap_or([1.0; 3])
        .map(|channel| channel.clamp(0.0, 1.0));
    let (dx, dy) = (left - x, top - y);
    let motion = if travel == [0.0; 2] {
        "vec2<f32>(0.0)".to_owned()
    } else {
        format!("(frame.cursor.xy - 0.5) * frame.cursor.z * vec2<f32>({travel_x}, {travel_y})")
    };
    let body = format!(
        r#"
@group(0) @binding(1) var art: texture_2d<f32>;
@group(0) @binding(2) var art_sampler: sampler;
fn layer(uv: vec2<f32>) -> vec4<f32> {{
    let p = vec2<f32>({dx}, {dy}) + uv * vec2<f32>({clip_w}, {clip_h}) - {motion};
    let c = vec2<f32>({cos}, {sin});
    let q = vec2<f32>(dot(p, c), dot(p, vec2<f32>(-c.y, c.x))) / vec2<f32>({w}, {h}) + 0.5;
    let rgba = textureSample(art, art_sampler, q);
    if any(q < vec2<f32>(0.0)) || any(q > vec2<f32>(1.0)) {{ return vec4<f32>(0.0); }}
    return rgba * vec4<f32>({r}, {g}, {b}, {alpha});
}}
"#
    );
    let mut layer = prepare_bitmap_layer(asset.texture, bitmap, Some(rect), &body)?;
    layer.additive = asset.additive || object_additive(object);
    Ok(Some(layer))
}

fn field(value: &Value) -> &Value {
    value.get("value").unwrap_or(value)
}

pub(super) fn number(value: &Value) -> Option<f64> {
    let value = field(value);
    let n: f64 = value.as_f64().or_else(|| value.as_str()?.parse().ok())?;
    (n.is_finite() && n.abs() <= 1.0e9).then_some(n)
}

fn dimension(value: &Value, default: f64) -> f64 {
    number(value).filter(|axis| *axis > 0.0).unwrap_or(default)
}

pub(super) fn vector<const N: usize>(value: &Value) -> Option<[f64; N]> {
    let value = field(value);
    let mut result = [0.0; N];
    if let Some(text) = value.as_str() {
        let mut words = text.split_whitespace();
        for result in &mut result {
            *result = words.next()?.parse().ok()?;
        }
    } else {
        for (index, result) in result.iter_mut().enumerate() {
            *result = number(value.get(index)?)?;
        }
    }
    result
        .iter()
        .all(|n| n.is_finite() && n.abs() <= 1.0e9)
        .then_some(result)
}
