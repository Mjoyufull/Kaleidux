//! Adapt authored scene data before the renderer loads its asset graph.
//! Generated files live in a private directory for the lifetime of the scene.

use anima::pkg::PackageFs;
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::fs;
use std::path::{Path, PathBuf};

mod effects;

pub(super) struct Prepared {
    pub root: PathBuf,
    pub entry: PathBuf,
    pub storage: Option<super::storage::Storage>,
    pub geometry: Option<super::geometry::Geometry>,
    _overlay: Option<tempfile::TempDir>,
}

pub(super) fn prepare(path: &Path, project: &mut Option<Value>) -> Result<Prepared> {
    let root = path.parent().context("Missing scene directory")?;
    let mut prepared = Prepared {
        root: root.to_owned(),
        entry: path.to_owned(),
        storage: None,
        geometry: None,
        _overlay: None,
    };
    let pkg = PackageFs::open(root)?;
    let text = if path.extension().is_some_and(|ext| ext == "pkg") {
        let name = if pkg.exists("scene.json") {
            "scene.json"
        } else {
            "gifscene.json"
        };
        pkg.read_to_string(name)?
    } else {
        fs::read_to_string(path)?
    };
    if text.contains("localStorage") {
        prepared.storage = Some(super::storage::Storage::open(
            root,
            project.get_or_insert_with(|| json!({})),
        )?);
    }
    if ![
        "animate",
        "isObjectValid",
        "createModelData",
        "CameraTransforms",
        "ActiveCamera",
        "effects",
        "model",
        "camera",
    ]
    .iter()
    .any(|term| text.contains(term))
    {
        return Ok(prepared);
    }
    let mut scene: Value = serde_json::from_str(&text)?;
    let mut changed = install_animation(&mut scene);
    let mut files = Vec::new();
    if let Some(objects) = scene["objects"].as_array_mut() {
        for object in objects {
            if let Some(effects) = object["effects"].as_array_mut() {
                for effect in effects {
                    changed |= effects::expand(&pkg, effect, &mut files)?;
                }
            }
        }
    }
    prepared.geometry = super::geometry::prepare(
        &pkg,
        &mut scene,
        project.as_ref(),
        prepared.storage.as_ref(),
    )?;
    if !changed && prepared.geometry.is_none() {
        return Ok(prepared);
    }
    let overlay = tempfile::Builder::new().prefix("kld-workshop-").tempdir()?;
    for item in fs::read_dir(root)? {
        let item = item?;
        if item.file_name() == "shaders" {
            continue;
        }
        std::os::unix::fs::symlink(item.path(), overlay.path().join(item.file_name()))?;
    }
    // Never write through a link into the project or a previous overlay.
    let dir = overlay.path().join("kld-generated");
    fs::create_dir(&dir)?;
    let shaders = overlay.path().join("shaders");
    fs::create_dir(&shaders)?;
    if root.join("shaders").is_dir() {
        for item in fs::read_dir(root.join("shaders"))? {
            let item = item?;
            std::os::unix::fs::symlink(item.path(), shaders.join(item.file_name()))?;
        }
    }
    for (name, data) in files {
        let dest = if name.ends_with(".json") {
            &dir
        } else {
            &shaders
        };
        let mut file = fs::File::create_new(dest.join(name))?;
        std::io::Write::write_all(&mut file, &data)?;
    }
    prepared.entry = dir.join("scene.json");
    fs::write(&prepared.entry, serde_json::to_vec(&scene)?)?;
    prepared.root = overlay.path().to_owned();
    prepared._overlay = Some(overlay);
    Ok(prepared)
}

fn install_animation(value: &mut Value) -> bool {
    let mut changed = false;
    match value {
        Value::Object(fields) => {
            if let Some(Value::String(source)) = fields.get_mut("script")
                && (source.contains("animate") || source.contains("isObjectValid"))
            {
                source.insert_str(0, include_str!("animation.js"));
                changed = true;
            }
            for child in fields.values_mut() {
                changed |= install_animation(child);
            }
        }
        Value::Array(items) => {
            for child in items {
                changed |= install_animation(child);
            }
        }
        _ => {}
    }
    changed
}

type Files = Vec<(String, Vec<u8>)>;

fn write_asset(files: &mut Files, asset: &Value) -> Result<Value> {
    ensure!(files.len() < 4096, "Excessive Workshop pass count");
    let name = format!("pass-{}.json", files.len());
    let path = json!(format!("kld-generated/{name}"));
    files.push((name, serde_json::to_vec(asset)?));
    Ok(path)
}
