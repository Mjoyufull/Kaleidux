//! The pinned loader accepts one material pass per definition entry. Expand
//! multi-pass materials and preserve the original scene override indices.

use super::{Files, write_asset};
use anima::pkg::PackageFs;
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::collections::BTreeMap;

pub(super) fn expand(pkg: &PackageFs, effect: &mut Value, files: &mut Files) -> Result<bool> {
    let Some(path) = effect["file"].as_str() else {
        return Ok(false);
    };
    let Ok(text) = pkg.read_to_string(path) else {
        return Ok(false);
    };
    let Ok(mut definition) = serde_json::from_str::<Value>(&text) else {
        return Ok(false);
    };
    let Some(passes) = definition["passes"].as_array().cloned() else {
        return Ok(false);
    };
    let materials: Vec<_> = passes
        .iter()
        .map(|pass| {
            pass["material"]
                .as_str()
                .and_then(|name| pkg.read_to_string(name).ok())
                .and_then(|data| serde_json::from_str::<Value>(&data).ok())
        })
        .collect();
    let combos = combinations(effect, &materials);
    let mut expanded = Vec::new();
    let mut overrides = Vec::new();
    let mut changed = false;
    let mut names = BTreeMap::new();
    if let Some(fbos) = definition["fbos"].as_array_mut() {
        let count = fbos.len();
        fbos.retain(|fbo| enabled(fbo, &combos));
        changed |= count != fbos.len();
    }
    for (index, pass) in passes.iter().enumerate() {
        let authored = &effect["passes"][index];
        if !enabled(pass, &combos) || !enabled(authored, &combos) {
            changed = true;
            continue;
        }
        if pass["command"] == "swap" {
            let Some(source) = pass["source"].as_str() else {
                continue;
            };
            let Some(target) = pass["target"].as_str() else {
                continue;
            };
            let a = names.remove(source).unwrap_or(source);
            let b = names.remove(target).unwrap_or(target);
            names.insert(source, b);
            names.insert(target, a);
            changed = true;
            continue;
        }
        let material = &materials[index];
        let layers = material
            .as_ref()
            .and_then(|value| value["passes"].as_array());
        let count = layers.map_or(1, Vec::len).max(1);
        ensure!(expanded.len() + count <= 256, "Too many passes in {path}");
        let selected: Vec<_> = (0..count)
            .filter(|&i| {
                layers
                    .and_then(|rows| rows.get(i))
                    .is_none_or(|layer| enabled(layer, &combos))
            })
            .collect();
        changed |= selected.len() != count;
        for (position, &subpass) in selected.iter().enumerate() {
            let mut stage = pass.clone();
            let last = position + 1 == selected.len();
            if count > 1 {
                let layer = &layers.unwrap()[subpass];
                stage["material"] = write_asset(files, &json!({"passes":[layer]}))?;
                if position > 0 {
                    stage.as_object_mut().unwrap().remove("bind");
                }
                if !last {
                    stage.as_object_mut().unwrap().remove("target");
                }
                changed = true;
            }
            if pass["command"] == "copy" && pass["material"].is_null() {
                stage["material"] = copy_material(files)?;
                stage["bind"] =
                    json!([{"index":0,"name":pass["source"].as_str().unwrap_or("previous")}]);
                changed = true;
            }
            if position == 0
                && let Some(bind) = authored["bind"].as_array()
            {
                let mut bindings = stage["bind"].as_array().cloned().unwrap_or_default();
                bindings.extend(bind.iter().cloned());
                stage["bind"] = Value::Array(bindings);
                changed = true;
            }
            if last && authored["target"].is_string() {
                stage["target"] = authored["target"].clone();
                changed = true;
            }
            if let Some(name) = stage["target"].as_str().and_then(|name| names.get(name)) {
                stage["target"] = json!(name);
            }
            if let Some(bindings) = stage["bind"].as_array_mut() {
                let count = bindings.len();
                bindings.retain(|binding| enabled(binding, &combos));
                changed |= count != bindings.len();
                for binding in bindings {
                    if let Some(name) = binding["name"].as_str().and_then(|name| names.get(name)) {
                        binding["name"] = json!(name);
                    }
                }
            }
            let feedback = stage["target"].as_str().filter(|name| {
                stage["bind"]
                    .as_array()
                    .is_some_and(|binds| binds.iter().any(|bind| bind["name"] == *name))
            });
            if let Some(target) = feedback {
                let target = target.to_owned();
                let scratch = feedback_buffer(&mut definition, &target);
                stage["target"] = json!(scratch);
                expanded.push(stage);
                overrides.push(authored.clone());
                expanded.push(json!({
                    "material":copy_material(files)?, "target":target,
                    "bind":[{"index":0,"name":scratch}]
                }));
                overrides.push(json!({}));
                changed = true;
            } else {
                expanded.push(stage);
                overrides.push(authored.clone());
            }
        }
    }
    // The upstream implicit chain uses the same texture for every intermediate
    // pass. Route longer chains through alternating named buffers to avoid
    // sampling the attachment which is currently being cleared and written.
    let implicit: Vec<_> = expanded
        .iter()
        .enumerate()
        .filter_map(|(index, stage)| stage["target"].is_null().then_some(index))
        .collect();
    if implicit.len() > 2 {
        let mut fbos = definition["fbos"].as_array().cloned().unwrap_or_default();
        for name in ["kld-step-a", "kld-step-b"] {
            fbos.push(json!({"name":name,"scale":1}));
        }
        definition["fbos"] = Value::Array(fbos);
        let mut previous = "previous";
        for (step, &index) in implicit.iter().enumerate() {
            let stage = &mut expanded[index];
            let mut bindings = stage["bind"].as_array().cloned().unwrap_or_default();
            for binding in &mut bindings {
                if binding["name"] == "previous" {
                    binding["name"] = json!(previous);
                }
            }
            if step > 0
                && !bindings.iter().any(|b| b["index"] == 0)
                && overrides[index]["textures"][0].is_null()
            {
                bindings.push(json!({"index":0,"name":previous}));
            }
            stage["bind"] = Value::Array(bindings);
            if step + 1 < implicit.len() {
                previous = if step % 2 == 0 {
                    "kld-step-a"
                } else {
                    "kld-step-b"
                };
                stage["target"] = json!(previous);
            }
        }
        changed = true;
    }
    if !changed {
        return Ok(false);
    }
    if expanded.is_empty() {
        effect["visible"] = Value::Bool(false);
        return Ok(true);
    }
    definition["passes"] = Value::Array(expanded);
    effect["file"] = write_asset(files, &definition)?;
    effect["passes"] = Value::Array(overrides);
    Ok(true)
}

// A named target retains its previous frame. The renderer clears attachments
// before drawing, so an in-place read must go through a same-size scratch FBO.
fn feedback_buffer(definition: &mut Value, target: &str) -> String {
    if !definition["fbos"].is_array() {
        definition["fbos"] = json!([]);
    }
    let fbos = definition["fbos"].as_array_mut().unwrap();
    let scale = fbos
        .iter()
        .find(|fbo| fbo["name"] == target)
        .and_then(|fbo| fbo["scale"].as_u64())
        .unwrap_or(1);
    let name = format!("kld-feedback-{}", fbos.len());
    fbos.push(json!({"name":name, "scale":scale}));
    name
}

fn combinations(effect: &Value, materials: &[Option<Value>]) -> BTreeMap<String, i64> {
    let mut result = BTreeMap::new();
    let passes = materials
        .iter()
        .flatten()
        .flat_map(|m| m["passes"].as_array().into_iter().flatten());
    let overrides = effect["passes"].as_array().into_iter().flatten();
    for pass in passes.chain(std::iter::once(effect)).chain(overrides) {
        if let Some(combos) = pass["combos"].as_object() {
            for (key, value) in combos {
                if let Some(number) = integer(value) {
                    result.insert(key.to_ascii_uppercase(), number);
                }
            }
        }
    }
    result
}

fn integer(value: &Value) -> Option<i64> {
    value
        .as_i64()
        .or_else(|| value.as_bool().map(i64::from))
        .or_else(|| value.as_str()?.parse().ok())
}

fn enabled(pass: &Value, combos: &BTreeMap<String, i64>) -> bool {
    let Some(conditions) = pass["conditions"].as_array() else {
        return true;
    };
    conditions.is_empty()
        || conditions.iter().any(|condition| {
            condition.as_object().is_some_and(|fields| {
                fields.iter().all(|(key, value)| {
                    let actual = combos
                        .get(&key.to_ascii_uppercase())
                        .copied()
                        .unwrap_or_default();
                    integer(value) == Some(actual)
                })
            })
        })
}

fn copy_material(files: &mut Files) -> Result<Value> {
    let name = format!("kld-copy-{}", files.len());
    files.push((
        format!("{name}.vert"),
        br#"
attribute vec3 a_Position;
attribute vec2 a_TexCoord;
varying vec2 v_TexCoord;
void main() {
    gl_Position = vec4(a_Position, 1.0);
    v_TexCoord = a_TexCoord;
}
"#
        .to_vec(),
    ));
    files.push((
        format!("{name}.frag"),
        br#"
uniform sampler2D g_Texture0;
varying vec2 v_TexCoord;
void main() { gl_FragColor = texture2D(g_Texture0, v_TexCoord); }
"#
        .to_vec(),
    ));
    write_asset(files, &json!({"passes":[{"shader":name}]}))
}
