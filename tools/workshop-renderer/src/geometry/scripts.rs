use super::{Camera, Model, media::Media, pointer::Pointer, vec};
use anima::render::{
    FrameInfo,
    scene::SceneRenderer,
    scenescript::{
        EffectSeed, LayerSeed, SceneScripts, ScriptField, ScriptOutput, ScriptTarget, SoundSeed,
        VideoTexSeed,
    },
};
use anyhow::{Context, Result};
use glam::Vec3;
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

pub(super) struct Host {
    scripts: SceneScripts,
    pending: Vec<ScriptOutput>,
    last: BTreeMap<(i64, &'static str), Value>,
    dynamic_models: BTreeSet<i64>,
    media: Media,
    pointer: Pointer,
}

impl Host {
    pub(super) fn prepare(
        pkg: &anima::pkg::PackageFs,
        objects: &mut [Value],
        models: &BTreeMap<i64, Model>,
        project: Option<&Value>,
        storage: Option<&super::super::storage::Storage>,
        camera: &Camera,
    ) -> Result<Option<Self>> {
        let needs_host = objects.iter().any(|object| {
            object.as_object().is_some_and(|fields| {
                fields.values().any(|field| {
                    field["script"].as_str().is_some_and(|source| {
                        !models.is_empty()
                            || source.contains("createModelData")
                            || source.contains("CameraTransforms")
                            || source.contains("ActiveCamera")
                    })
                })
            })
        });
        if !needs_host {
            return Ok(None);
        }
        let mut props = Map::new();
        if let Some(properties) = project.and_then(|p| p["general"]["properties"].as_object()) {
            for (key, prop) in properties {
                props.insert(key.clone(), prop["value"].clone());
            }
        }
        let initial = storage.map(super::super::storage::Storage::initial);
        let mut scripts = SceneScripts::new_with_storage(&props, initial.as_ref())
            .context("Creating Workshop property script host")?;
        let layers: Vec<_> = objects
            .iter()
            .enumerate()
            .map(|(index, object)| seed(pkg, object, index))
            .collect();
        for layer in &layers {
            scripts.add_layer(layer);
        }
        scripts.link_parents();
        for (index, layer) in objects.iter_mut().enumerate() {
            let id = layer["id"].as_i64().unwrap_or(index as i64 + 1);
            bind_layer(&mut scripts, layer, id, camera);
            bind_effects(&mut scripts, layer, id, camera);
        }
        let pending = scripts.finalize_init();
        for error in scripts.errors() {
            eprintln!("[WORKSHOP] {error}");
        }
        let layers = layers
            .into_iter()
            .filter(|layer| scripts.is_cursor_layer(layer.id))
            .collect();
        Ok(Some(Self {
            scripts,
            pending,
            last: BTreeMap::new(),
            dynamic_models: BTreeSet::new(),
            media: Media::default(),
            pointer: Pointer::new(layers, camera.canvas),
        }))
    }

    pub(super) fn uses_media(&self) -> bool {
        self.scripts.uses_media()
    }

    pub(super) fn apply_properties(&mut self, changed: &Map<String, Value>) {
        self.pending
            .extend(self.scripts.apply_user_properties(changed, &[]));
    }

    pub(super) fn tick(
        &mut self,
        scene: &mut SceneRenderer,
        frame: &FrameInfo,
        models: &mut BTreeMap<i64, Model>,
    ) -> Option<Value> {
        let size = [frame.width as f32, frame.height as f32];
        let world = self.pointer.world(frame);
        let events = self.pointer.events(frame, world);
        let screen = [frame.mouse[0] / size[0], frame.mouse[1] / size[1]];
        let now = anima::render::text::local_time();
        let daytime = (now.hour * 3600 + now.minute * 60 + now.second) as f32 / 86400.0;
        let media = if self.uses_media() {
            self.media.events(frame.media.as_ref())
        } else {
            Vec::new()
        };
        self.pending.extend(self.scripts.tick_with_input(
            frame.time as f32,
            frame.delta as f32,
            daytime,
            world,
            self.pointer.canvas,
            size,
            Some(&frame.spectrum),
            &[],
            screen,
            frame.mouse_down,
            &events,
            &media,
        ));
        let mut updates = Vec::new();
        for output in self.pending.drain(..) {
            let value = output.value;
            let (id, name, value) = match output.target {
                ScriptTarget::SceneCreateLayer { id } => {
                    if value["kind"] == "model" {
                        self.dynamic_models.insert(id);
                        continue;
                    }
                    (id, "create", value)
                }
                ScriptTarget::SceneDestroyLayer { id } => {
                    self.last.retain(|(layer, _), _| *layer != id);
                    if self.dynamic_models.remove(&id) || models.remove(&id).is_some() {
                        continue;
                    }
                    (id, "destroy", value)
                }
                ScriptTarget::SceneSortLayer { id } => (id, "sort", value),
                ScriptTarget::Layer { id, field } => {
                    self.pointer.update(id, field, &value);
                    if let Some(model) = models.get_mut(&id) {
                        let mut state = std::mem::take(&mut model.state);
                        state[field.as_str()] = value;
                        model.update(&state);
                        continue;
                    }
                    if self.dynamic_models.contains(&id) {
                        continue;
                    }
                    let key = (id, field.as_str());
                    if self.last.get(&key) == Some(&value) {
                        continue;
                    }
                    self.last.insert(key, value.clone());
                    (id, field.as_str(), value)
                }
                ScriptTarget::EffectVisible {
                    layer_id,
                    effect_idx,
                } => (layer_id, "effect", json!([effect_idx, value])),
                ScriptTarget::EffectConstant {
                    layer_id,
                    effect_idx,
                    pass_idx,
                    key,
                } => {
                    let key = constant_key(layer_id, effect_idx, pass_idx, &key);
                    scene.apply_property(&key, &encode(&value));
                    continue;
                }
                ScriptTarget::SoundControl { layer_id } => (layer_id, "sound", value),
                ScriptTarget::VideoTexture { layer_id } => (layer_id, "video", value),
                ScriptTarget::LayerSolid { id } => (id, "solid", value),
                _ => continue,
            };
            updates.push(json!([id, name, value]));
        }
        if !updates.is_empty() {
            scene.apply_property("__kld_updates", &Value::Array(updates).to_string());
        }
        self.scripts.take_storage_update()
    }
}

fn constant_key(id: i64, effect: usize, pass: usize, key: &str) -> String {
    format!(
        "__kld_effect_{id}_{effect}_{pass}_{}",
        key.to_ascii_lowercase()
    )
}

fn encode(value: &Value) -> String {
    match value {
        Value::String(s) => s.clone(),
        Value::Array(values) => values
            .iter()
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join(" "),
        other => other.to_string(),
    }
}

fn bind_layer(scripts: &mut SceneScripts, layer: &mut Value, id: i64, camera: &Camera) {
    for field in [
        ScriptField::Alpha,
        ScriptField::Visible,
        ScriptField::Origin,
        ScriptField::Angles,
        ScriptField::Scale,
        ScriptField::Text,
        ScriptField::Color,
        ScriptField::Volume,
    ] {
        let name = field.as_str();
        let Some(source) = layer[name]["script"].as_str() else {
            continue;
        };
        let source = script_source(source, camera);
        let initial = layer[name]["value"].clone();
        let props = layer[name]["scriptproperties"]
            .as_object()
            .cloned()
            .unwrap_or_default();
        scripts.add_property_script(id, field, &source, initial.clone(), &props, None);
        layer[name] = initial;
    }
}

fn script_source(source: &str, camera: &Camera) -> String {
    format!(
        "{}\nglobalThis.__kld_camera = {};\n{}\n{source}",
        include_str!("../animation.js"),
        camera.initial,
        include_str!("../geometry.js")
    )
}

fn bind_effects(scripts: &mut SceneScripts, layer: &mut Value, id: i64, camera: &Camera) {
    let Some(effects) = layer["effects"].as_array_mut() else {
        return;
    };
    for (index, effect) in effects.iter_mut().enumerate() {
        let visible = effect["visible"].get("value").unwrap_or(&effect["visible"]) != false;
        scripts.add_effect(&EffectSeed {
            layer_id: id,
            effect_idx: index,
            id: effect["id"].as_i64(),
            name: effect["name"].as_str().unwrap_or_default().into(),
            visible,
        });
        if let Some(source) = effect["visible"]["script"].as_str() {
            let props = effect["visible"]["scriptproperties"]
                .as_object()
                .cloned()
                .unwrap_or_default();
            scripts.add_effect_visible_script(
                id,
                index,
                &script_source(source, camera),
                visible,
                &props,
            );
            effect["visible"] = Value::Bool(visible);
        }
        let Some(passes) = effect["passes"].as_array_mut() else {
            continue;
        };
        for (pass, data) in passes.iter_mut().enumerate() {
            let Some(constants) = data["constantshadervalues"].as_object_mut() else {
                continue;
            };
            for (name, value) in constants {
                let Some(source) = value["script"].as_str() else {
                    continue;
                };
                let initial = value.get("value").cloned().unwrap_or(json!(0.0));
                let props = value["scriptproperties"]
                    .as_object()
                    .cloned()
                    .unwrap_or_default();
                scripts.add_effect_constant_script(
                    id,
                    index,
                    pass,
                    name,
                    &script_source(source, camera),
                    initial.clone(),
                    &props,
                    None,
                );
                *value = json!({"user":constant_key(id, index, pass, name),"value":initial});
            }
        }
    }
}

fn seed(pkg: &anima::pkg::PackageFs, layer: &Value, index: usize) -> LayerSeed {
    let value = |name: &str| layer[name].get("value").unwrap_or(&layer[name]);
    let string = |name: &str| value(name).as_str().unwrap_or_default().to_owned();
    let size = vec(&layer["size"], Vec3::ZERO);
    let image = string("image");
    let video = if image.ends_with(".json") {
        pkg.read_to_string(&image)
            .ok()
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .and_then(|model| pkg.read_to_string(model["material"].as_str()?).ok())
            .and_then(|text| serde_json::from_str::<Value>(&text).ok())
            .and_then(|material| pkg.video_file(material["passes"][0]["textures"][0].as_str()?))
    } else {
        pkg.video_file(&image)
    };
    let sound = !layer["sound"].is_null();
    LayerSeed {
        id: layer["id"].as_i64().unwrap_or(index as i64 + 1),
        name: string("name"),
        kind: if !layer["camera"].is_null() {
            "camera"
        } else if sound {
            "sound"
        } else if layer["text"].is_null() {
            "image"
        } else {
            "text"
        }
        .into(),
        visible: value("visible") != false,
        solid: layer["solid"] != false,
        alpha: value("alpha").as_f64().unwrap_or(1.0) as f32,
        origin: vec(&layer["origin"], Vec3::ZERO).to_array(),
        scale: vec(&layer["scale"], Vec3::ONE).to_array(),
        angles: vec(&layer["angles"], Vec3::ZERO).to_array(),
        color: vec(&layer["color"], Vec3::ONE).to_array(),
        size: [size.x, size.y],
        align: string("alignment"),
        horizontal_align: string("horizontalalign"),
        vertical_align: string("verticalalign"),
        point_size: value("pointsize").as_f64().unwrap_or(32.0) as f32,
        font: string("font"),
        image,
        text: string("text"),
        parent: layer["parent"].as_i64(),
        tex_anim: None,
        video_tex: video.map(|_| VideoTexSeed {
            duration: 0.0,
            current_time: 0.0,
            playing: true,
            rate: 1.0,
        }),
        sound: sound.then(|| SoundSeed {
            volume: value("volume").as_f64().unwrap_or(1.0) as f32,
            playing: layer["startpaused"] != true,
        }),
    }
}
