use super::MonitorManager;
use crate::cache::taste::DisplayProfile;
use anyhow::Result;
use std::path::{Path, PathBuf};

impl MonitorManager {
    pub(super) fn sync_queue_preferences(&mut self) {
        if let Some(queue) = &mut self.shared_queue {
            queue.preference_outputs.clear();
            queue
                .preference_outputs
                .extend(self.outputs.keys().cloned());
        }
        for (group, queue) in &mut self.group_queues {
            queue.preference_outputs.clear();
            queue.preference_outputs.extend(
                self.output_groups
                    .iter()
                    .filter(|(name, id)| *id == group && self.outputs.contains_key(*name))
                    .map(|(name, _)| name.clone()),
            );
        }
    }

    pub(crate) fn pregame(
        &self,
        palette_seconds: Option<u8>,
        depth_tool: Option<PathBuf>,
        shutdown: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) -> Result<()> {
        anyhow::ensure!(
            palette_seconds.is_none_or(|seconds| (1..=60).contains(&seconds)),
            "Palette duration must be 1–60 seconds"
        );
        let paths: std::collections::HashSet<_> = self
            .shared_queue
            .iter()
            .chain(self.group_queues.values())
            .chain(
                self.outputs
                    .values()
                    .filter_map(|output| output.queue.as_ref()),
            )
            .flat_map(|queue| queue.pool.iter())
            .filter(|path| {
                !crate::media_source::MediaSource::is_virtual(path)
                    && !crate::renderer::is_shader_file(path)
                    && !crate::scene::is_scene(path)
            })
            .cloned()
            .collect();
        anyhow::ensure!(!paths.is_empty(), "No configured wallpaper files");
        use std::sync::atomic::Ordering;
        anyhow::ensure!(
            !self.cache.profiling.swap(true, Ordering::AcqRel),
            "Library profiling is already running"
        );
        let cache = self.cache.clone();
        let task = crate::background::spawn_blocking_tracked(
            crate::background::BackgroundWorkKind::QueueDiscovery,
            move || {
                crate::cache::profile::run(
                    &cache,
                    paths.into_iter().collect(),
                    palette_seconds,
                    depth_tool,
                    &shutdown,
                );
                cache.profiling.store(false, Ordering::Release);
            },
        );
        if task.is_none() {
            self.cache.profiling.store(false, Ordering::Release);
            anyhow::bail!("Background workers are busy");
        }
        Ok(())
    }

    pub(crate) fn register_display(&self, profile: DisplayProfile) {
        let mut store = self.cache.taste.write();
        if store.displays.get(&profile.name) != Some(&profile) {
            store.displays.insert(profile.name.clone(), profile);
            self.cache
                .rating_revision
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
    }

    pub(crate) fn rating_revision(&self) -> u64 {
        self.cache
            .rating_revision
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn has_display_profile(&self, name: &str) -> bool {
        self.cache.taste.read().displays.contains_key(name)
    }

    pub(crate) fn rate_wallpaper(&self, path: &Path, output: &str, multiplier: f32) -> Result<()> {
        anyhow::ensure!(
            multiplier.is_finite() && multiplier >= 0.0,
            "Invalid rating multiplier"
        );
        let profile = self
            .cache
            .taste
            .read()
            .displays
            .get(output)
            .cloned()
            .ok_or_else(|| anyhow::anyhow!("Unknown display {output}"))?;
        self.cache.update_taste(path, |record| {
            record.ratings.retain(|(display, _)| display.name != output);
            record.ratings.push((profile, multiplier));
        })?;
        self.cache
            .rating_revision
            .fetch_add(1, std::sync::atomic::Ordering::Release);
        Ok(())
    }

    pub(crate) fn wallpaper_rating(&self, path: &Path, output: &str) -> f32 {
        if let Some(value) = self.cache.taste.read().rating(path, Some(output)) {
            return value;
        }
        self.cache
            .get_file_stats(path)
            .ok()
            .flatten()
            .map_or(1.0, |stats| {
                if stats.love_multiplier > 0.0 {
                    stats.love_multiplier
                } else {
                    1.0
                }
            })
    }

    pub(crate) fn record_manual_selection(&self, path: &str, output: &Option<String>) {
        let Ok(path) = PathBuf::from(path).canonicalize() else {
            return;
        };
        if !self.outputs.iter().any(|(name, state)| {
            output.as_ref().is_none_or(|selected| selected == name)
                && state
                    .config
                    .path
                    .as_ref()
                    .and_then(|root| root.canonicalize().ok())
                    .is_some_and(|root| root.is_dir() && path.starts_with(root))
        }) {
            return;
        }
        if let Err(error) = self.cache.update_taste(&path, |record| {
            record.manual_count = record.manual_count.saturating_add(1);
            record.last_manual = chrono::Utc::now().timestamp();
        }) {
            tracing::warn!("Could not record manual wallpaper selection: {error:#}");
        }
    }
}
