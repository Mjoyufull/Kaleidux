//! Each renderer writes its own snapshot. Merge changed keys under a project
//! lock so a second output cannot overwrite unrelated changes with old values.

use anyhow::{Context, Result, ensure};
use serde_json::{Map, Value};
use std::collections::hash_map::DefaultHasher;
use std::fs::{self, File};
use std::hash::{Hash, Hasher};
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime};

type Keys = Map<String, Value>;

pub(super) struct Storage {
    shared: PathBuf,
    private: PathBuf,
    baseline: Keys,
    model_baseline: Keys,
    last_check: Instant,
    modified: Option<SystemTime>,
}

impl Storage {
    pub(super) fn open(root: &Path, project: &mut Value) -> Result<Self> {
        let id = project["workshopid"]
            .as_u64()
            .or_else(|| project["workshopid"].as_str()?.parse().ok())
            .filter(|id| *id != 0);
        let key = if let Some(id) = id {
            id.to_string()
        } else {
            let mut hash = DefaultHasher::new();
            root.hash(&mut hash);
            format!("local_{:016x}", hash.finish())
        };
        let base = anima::util::data_dir();
        let dir = base
            .parent()
            .context("Missing data directory")?
            .join("kaleidux/scenescript");
        fs::create_dir_all(&dir)?;
        let shared = dir.join(format!("{key}.json"));
        let _lock = lock(&shared)?;
        let baseline = read(&shared)?;
        let handle = format!("kaleidux_{}_{}", std::process::id(), key);
        project["workshopid"] = Value::String(handle.clone());
        let private = base.join("scenescript").join(format!("{handle}.json"));
        anima::util::atomic_write(&private, &serde_json::to_vec(&baseline)?)?;
        let modified = private.metadata()?.modified().ok();
        Ok(Self {
            shared,
            private,
            model_baseline: baseline.clone(),
            baseline,
            last_check: Instant::now(),
            modified,
        })
    }

    pub(super) fn initial(&self) -> Value {
        Value::Object(self.baseline.clone())
    }

    pub(super) fn merge_model(&mut self, mut current: Keys) -> Result<()> {
        current.remove("__kld_geometry");
        current.remove("__kld_camera");
        current.remove("__kld_active");
        merge(&self.shared, &mut self.model_baseline, current)
    }

    pub(super) fn flush(&mut self, force: bool) -> Result<()> {
        if !force && self.last_check.elapsed() < Duration::from_secs(2) {
            return Ok(());
        }
        self.last_check = Instant::now();
        let modified = self.private.metadata()?.modified().ok();
        if !force && modified.is_some() && modified == self.modified {
            return Ok(());
        }
        let current = read(&self.private)?;
        merge(&self.shared, &mut self.baseline, current)?;
        self.modified = modified;
        Ok(())
    }
}

fn merge(path: &Path, baseline: &mut Keys, current: Keys) -> Result<()> {
    if current == *baseline {
        return Ok(());
    }
    let _lock = lock(path)?;
    let mut merged = read(path)?;
    for key in baseline.keys() {
        if !current.contains_key(key) {
            merged.remove(key);
        }
    }
    for (key, value) in &current {
        if baseline.get(key) != Some(value) {
            merged.insert(key.clone(), value.clone());
        }
    }
    let data = serde_json::to_vec(&merged)?;
    ensure!(data.len() <= 8 * 1024 * 1024, "Scene storage exceeds 8 MiB");
    anima::util::atomic_write(path, &data)?;
    *baseline = current;
    Ok(())
}

fn lock(path: &Path) -> Result<File> {
    let file = File::options()
        .create(true)
        .truncate(false)
        .write(true)
        .open(path.with_extension("lock"))?;
    file.lock()?;
    Ok(file)
}

fn read(path: &Path) -> Result<Keys> {
    let file = match File::open(path) {
        Ok(file) => file,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(Keys::new()),
        Err(error) => return Err(error.into()),
    };
    ensure!(
        file.metadata()?.len() <= 8 * 1024 * 1024,
        "Scene storage exceeds 8 MiB"
    );
    Ok(serde_json::from_reader(file)?)
}

impl Drop for Storage {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.private);
    }
}
