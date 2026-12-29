use crate::cache::FileCache;
use crate::metrics::PerformanceMetrics;
use crate::orchestration::{Config, MonitorBehavior, OutputConfig};
use crate::queue::Playlist;
use crate::queue::SmartQueue;
use anyhow::Result;
use kaleidux_common::{BlacklistCommand, KEntry, PlaylistCommand, Response};
use std::collections::{BTreeSet, HashMap};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Instant;
use tracing::debug;

mod add_output;
mod config;
mod config_queue;
mod deadline;
mod deferred_output;
mod excerpts;
mod manual_queue;
mod manual_selection;
mod output;
mod power;
pub(crate) mod preview;
mod schedule;
mod shared_join;
mod taste;

pub use output::OutputOrchestrator;
use output::{content_load_timeout, independent_phase_offset};
pub struct MonitorManager {
    config: Config,
    pub outputs: HashMap<String, OutputOrchestrator>,
    shared_queue: Option<SmartQueue>,
    group_queues: HashMap<usize, SmartQueue>, // Per-group queues
    output_groups: HashMap<String, usize>,    // output_name -> group_id
    shared_display_start_time: Option<Instant>, // For synchronized outputs - shared display start time
    group_display_start_times: HashMap<usize, Instant>, // For grouped outputs - per-group display start time
    cache: Arc<FileCache>,                              // Shared cache instance for all queues
    metrics: Option<Arc<PerformanceMetrics>>,           // Shared metrics instance
    preview_active: bool,
    battery_paused: bool,
    manual_paused: bool,             // Global manual pause state
    pause_reasons: BTreeSet<String>, // Named pause reasons (inhibitors)
    power_suspended: bool,           // Automatic pause while every compositor output is powered off
    // In-memory cache of discovered file lists per directory path.
    // Avoids re-scanning the same directory when multiple outputs share the same path.
    discovered_files_cache: HashMap<PathBuf, Arc<Vec<PathBuf>>>,
    pending_output_queues: deferred_output::PendingOutputQueues,
    shared_join_retries: HashMap<String, (PathBuf, Instant)>,
    output_power_paused: HashMap<String, Instant>,
}

impl MonitorManager {
    pub(crate) fn spans_outputs(&self) -> bool {
        self.config.global.span
    }

    pub(crate) fn battery_policy(&self) -> Option<crate::runtime::battery::BatteryPolicy> {
        self.config.global.battery
    }

    pub(crate) fn layer_rules(&self) -> &[crate::runtime::layer_rules::LayerRule] {
        &self.config.global.layer_rules
    }

    pub(crate) fn desktop_audio_source(&self) -> Option<&str> {
        self.config.global.desktop_audio.then(|| {
            self.config
                .global
                .desktop_audio_source
                .as_deref()
                .unwrap_or("@DEFAULT_MONITOR@")
        })
    }

    pub fn remove_output(&mut self, name: &str) {
        self.outputs.remove(name);
        if self.cache.taste.write().displays.remove(name).is_some() {
            self.cache
                .rating_revision
                .fetch_add(1, std::sync::atomic::Ordering::Release);
        }
        self.shared_join_retries.remove(name);
        self.output_power_paused.remove(name);
        self.cancel_output_queue(name);
        if self.outputs.is_empty() {
            self.shared_queue = None;
            self.shared_display_start_time = None;
        }
        let Some(group_id) = self.output_groups.remove(name) else {
            return;
        };
        if !self.output_groups.values().any(|id| *id == group_id) {
            self.group_queues.remove(&group_id);
            self.group_display_start_times.remove(&group_id);
        }
    }

    pub(crate) fn shares_playback_with(&self, left: &str, right: &str) -> bool {
        match self.config.global.monitor_behavior {
            MonitorBehavior::Synchronized => true,
            MonitorBehavior::Grouped(_) => self
                .output_groups
                .get(left)
                .is_some_and(|group| self.output_groups.get(right) == Some(group)),
            MonitorBehavior::Independent => false,
        }
    }

    pub(crate) fn native_decode_group(&self, output: &str, batch: u64) -> u64 {
        use std::hash::{DefaultHasher, Hash, Hasher};
        let mut group = DefaultHasher::new();
        (batch, self.excerpt_request(output).1).hash(&mut group);
        let behavior = &self.config.global.monitor_behavior;
        if *behavior == MonitorBehavior::Synchronized {
            0_u8.hash(&mut group);
        } else if matches!(behavior, MonitorBehavior::Grouped(_))
            && let Some(id) = self.output_groups.get(output)
        {
            (1_u8, id).hash(&mut group);
        } else {
            (2_u8, output).hash(&mut group);
        }
        group.finish()
    }

    pub fn love_file(&mut self, path: String, multiplier: f32) -> Result<()> {
        let path = PathBuf::from(path);
        anyhow::ensure!(
            multiplier.is_finite() && multiplier > 0.0,
            "Invalid love multiplier"
        );
        let original = self.cache.set_love_multiplier(&path, multiplier)?;
        if let Some(queue) = &mut self.shared_queue {
            queue.update_love_multiplier(&path, &original);
        }
        for queue in self.group_queues.values_mut() {
            queue.update_love_multiplier(&path, &original);
        }
        for orch in self.outputs.values_mut() {
            if let Some(queue) = &mut orch.queue {
                queue.update_love_multiplier(&path, &original);
            }
        }
        Ok(())
    }

    pub fn unlove_file(&mut self, path: String) -> Result<()> {
        self.love_file(path, 1.0)
    }

    pub(crate) fn love_heart_position(&self) -> Option<[f32; 2]> {
        let global = &self.config.global;
        let position = global.love_heart_position.unwrap_or([0.91, 0.88]);
        (global.love_heart.unwrap_or(true) && position.iter().all(|value| value.is_finite()))
            .then(|| position.map(|value| value.clamp(0.0, 1.0)))
    }

    pub(crate) fn animate_loved_wallpapers(&self) -> bool {
        self.config
            .global
            .love_heart_animate_on_show
            .unwrap_or(true)
    }

    pub fn get_loveitlist(&self) -> Vec<KEntry> {
        let mut list: HashMap<_, _> = self
            .cache
            .get_all_file_stats()
            .unwrap_or_default()
            .into_iter()
            .filter(|(_, stats)| stats.love_multiplier > 1.0)
            .map(|(path, stats)| {
                (
                    path.to_string_lossy().into_owned(),
                    (stats.love_multiplier, stats.count),
                )
            })
            .collect();
        for (path, (_, count)) in &mut list {
            let path = std::path::Path::new(path.as_str());
            for queue in self
                .shared_queue
                .iter()
                .chain(self.group_queues.values())
                .chain(
                    self.outputs
                        .values()
                        .filter_map(|output| output.queue.as_ref()),
                )
            {
                if let Some(stats) = queue.stats.files.peek(path) {
                    *count = (*count).max(stats.count);
                }
            }
        }
        let mut entries: Vec<_> = list
            .into_iter()
            .map(|(path, (multiplier, count))| KEntry {
                path,
                multiplier,
                count,
                output: None,
            })
            .collect();
        let taste = self.cache.taste.read();
        for (path, record) in &taste.records {
            for (display, multiplier) in &record.ratings {
                if *multiplier == 1.0 {
                    continue;
                }
                entries.push(KEntry {
                    path: path.to_string_lossy().into_owned(),
                    multiplier: *multiplier,
                    count: record.manual_count,
                    output: Some(display.name.clone()),
                });
            }
        }
        entries.sort_by(|a, b| a.path.cmp(&b.path).then_with(|| a.output.cmp(&b.output)));
        entries
    }

    pub fn get_output_config(&self, name: &str) -> Option<&OutputConfig> {
        self.outputs.get(name).map(|o| &o.config)
    }

    /// Mark that transition has completed for an output (called when transition progress >= 1.0)
    /// For synchronized mode, uses shared display start time (first output to complete)
    /// For grouped mode, uses group display start time (first output in group to complete)
    /// For independent mode, each output has its own display start time
    pub fn mark_transition_completed(&mut self, name: &str) {
        let now = Instant::now();

        match &self.config.global.monitor_behavior {
            MonitorBehavior::Synchronized => {
                // For synchronized mode, use shared display start time
                // Set it when first output completes transition
                if self.shared_display_start_time.is_none() {
                    self.shared_display_start_time = Some(now);
                    debug!(
                        "Synchronized mode: First output ({}) completed transition - shared display timer started",
                        name
                    );
                }
                // All synchronized outputs use the shared time
                if let Some(orch) = self.outputs.get_mut(name) {
                    orch.display_start_time = self.shared_display_start_time;
                }
            }
            MonitorBehavior::Grouped(_) => {
                // For grouped mode, use per-group display start time
                if let Some(gid) = self.output_groups.get(name) {
                    // Set group time when first output in group completes transition
                    if !self.group_display_start_times.contains_key(gid) {
                        self.group_display_start_times.insert(*gid, now);
                        debug!(
                            "Group {}: First output ({}) completed transition - group display timer started",
                            gid, name
                        );
                    }
                    // All outputs in group use the group time
                    if let Some(orch) = self.outputs.get_mut(name) {
                        orch.display_start_time = self.group_display_start_times.get(gid).copied();
                    }
                } else {
                    // Not in a group, treat as independent
                    if let Some(orch) = self.outputs.get_mut(name) {
                        orch.mark_transition_completed();
                    }
                }
            }
            MonitorBehavior::Independent => {
                // For independent mode, each output has its own timer
                if let Some(orch) = self.outputs.get_mut(name) {
                    orch.mark_transition_completed();
                }
            }
        }
    }

    pub fn handle_playlist_command(&mut self, cmd: PlaylistCommand) -> Response {
        match cmd {
            PlaylistCommand::Create { name } => {
                let playlist = Playlist {
                    paths: Vec::new(),
                    strategy: crate::orchestration::SortingStrategy::Loveit,
                    enabled: true,
                };
                let errors = self.apply_to_all_queues(|q| {
                    q.stats.playlists.insert(name.clone(), playlist.clone());
                    q.save_stats()
                });
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            PlaylistCommand::Delete { name } => {
                let errors = self.apply_to_all_queues(|q| {
                    q.stats.playlists.remove(&name);
                    q.save_stats()
                });
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            PlaylistCommand::Add { name, path } => {
                let path_buf = PathBuf::from(path);
                let errors = self.apply_to_all_queues(|q| {
                    if let Some(pl) = q.stats.playlists.get_mut(&name) {
                        if !pl.paths.contains(&path_buf) {
                            pl.paths.push(path_buf.clone());
                        }
                    }
                    q.save_stats()
                });
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            PlaylistCommand::Remove { name, path } => {
                let path_buf = PathBuf::from(path);
                let errors = self.apply_to_all_queues(|q| {
                    if let Some(pl) = q.stats.playlists.get_mut(&name) {
                        pl.paths.retain(|p| p != &path_buf);
                    }
                    q.save_stats()
                });
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            PlaylistCommand::Load { name } => {
                let errors = self.apply_to_all_queues(|q| {
                    q.set_playlist(name.clone())?;
                    q.save_stats()
                });
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            PlaylistCommand::List => {
                // Get from first available queue
                if let Some(q) = self.get_any_queue() {
                    let names: Vec<String> = q.stats.playlists.keys().cloned().collect();
                    Response::Playlists(names)
                } else {
                    Response::Playlists(Vec::new())
                }
            }
        }
    }

    pub fn handle_blacklist_command(&mut self, cmd: BlacklistCommand) -> Response {
        match cmd {
            BlacklistCommand::Add { path } => {
                let path_buf = PathBuf::from(path);
                let errors = self.apply_to_all_queues(|q| q.blacklist_file(path_buf.clone()));
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            BlacklistCommand::Remove { path } => {
                let path_buf = PathBuf::from(path);
                let errors = self.apply_to_all_queues(|q| q.unblacklist_file(path_buf.clone()));
                if let Some(e) = errors.first() {
                    Response::Error(e.to_string())
                } else {
                    Response::Ok
                }
            }
            BlacklistCommand::List => {
                if let Some(q) = self.get_any_queue() {
                    let paths: Vec<String> = q
                        .stats
                        .blacklist
                        .iter()
                        .map(|path| path.to_string_lossy().to_string())
                        .collect();
                    Response::Blacklist(paths)
                } else {
                    Response::Blacklist(Vec::new())
                }
            }
        }
    }

    fn apply_to_all_queues<F>(&mut self, mut f: F) -> Vec<anyhow::Error>
    where
        F: FnMut(&mut SmartQueue) -> Result<()>,
    {
        let mut errors = Vec::new();
        if let Some(q) = &mut self.shared_queue {
            if let Err(e) = f(q) {
                errors.push(e);
            }
        }
        for q in self.group_queues.values_mut() {
            if let Err(e) = f(q) {
                errors.push(e);
            }
        }
        for orch in self.outputs.values_mut() {
            if let Some(q) = &mut orch.queue {
                if let Err(e) = f(q) {
                    errors.push(e);
                }
            }
        }
        errors
    }

    /// Flush pending stats updates from all queues (batched write)
    pub fn flush_all_stats(&mut self) -> Result<()> {
        let mut first_err = None;
        if let Some(q) = &mut self.shared_queue {
            if let Err(e) = q.flush_stats() {
                first_err = first_err.or(Some(e));
            }
        }
        for q in self.group_queues.values_mut() {
            if let Err(e) = q.flush_stats() {
                first_err = first_err.or(Some(e));
            }
        }
        for orch in self.outputs.values_mut() {
            if let Some(q) = &mut orch.queue {
                if let Err(e) = q.flush_stats() {
                    first_err = first_err.or(Some(e));
                }
            }
        }

        if let Some(e) = first_err {
            Err(e)
        } else {
            Ok(())
        }
    }

    pub(crate) fn has_pending_stats(&self) -> bool {
        self.shared_queue
            .iter()
            .chain(self.group_queues.values())
            .chain(
                self.outputs
                    .values()
                    .filter_map(|output| output.queue.as_ref()),
            )
            .any(SmartQueue::has_pending_stats)
    }

    /// Forward filesystem watcher events to all active queues for incremental pool updates
    pub fn apply_pool_events(&mut self, events: Vec<crate::cache::PoolEvent>) {
        if events.is_empty() {
            return;
        }

        self.note_output_queue_events(&events);
        // Process events to invalidate our internal cache
        for event in &events {
            match event {
                crate::cache::PoolEvent::Added(path)
                | crate::cache::PoolEvent::Removed(path)
                | crate::cache::PoolEvent::Modified(path) => {
                    self.invalidate_cache(path);
                }
                crate::cache::PoolEvent::Rescan(_) => {
                    self.discovered_files_cache.clear();
                }
            }
        }

        let mut pending_rescans: std::collections::HashSet<PathBuf> = events
            .iter()
            .filter_map(|event| match event {
                crate::cache::PoolEvent::Rescan(root) => Some(root.clone()),
                _ => None,
            })
            .collect();
        let events_for_queue =
            |queue: &SmartQueue, pending: &mut std::collections::HashSet<PathBuf>| {
                events
                    .iter()
                    .filter_map(|event| match event {
                        crate::cache::PoolEvent::Rescan(root) => (root == &queue.root_path
                            && pending.remove(root))
                        .then(|| event.clone()),
                        _ => Some(event.clone()),
                    })
                    .collect()
            };

        if let Some(q) = &mut self.shared_queue {
            let queue_events = events_for_queue(q, &mut pending_rescans);
            q.apply_pool_events(queue_events);
        }
        for q in self.group_queues.values_mut() {
            let queue_events = events_for_queue(q, &mut pending_rescans);
            q.apply_pool_events(queue_events);
        }
        for orch in self.outputs.values_mut() {
            if let Some(q) = &mut orch.queue {
                let queue_events = events_for_queue(q, &mut pending_rescans);
                q.apply_pool_events(queue_events);
            }
        }
    }

    fn get_any_queue(&self) -> Option<&SmartQueue> {
        if let Some(q) = &self.shared_queue {
            return Some(q);
        }
        if let Some(q) = self.group_queues.values().next() {
            return Some(q);
        }
        for orch in self.outputs.values() {
            if let Some(q) = &orch.queue {
                return Some(q);
            }
        }
        None
    }

    pub fn invalidate_cache(&mut self, path: &std::path::Path) {
        // A nested file changes every cached ancestor root, not only its parent.
        self.discovered_files_cache
            .retain(|root, _| !path.starts_with(root));
    }

    pub fn get_history(&self, output_name: Option<String>) -> Vec<String> {
        let history = Vec::new();
        let to_strings =
            |paths: &std::collections::VecDeque<crate::queue::QueueEntry>| -> Vec<String> {
                paths
                    .iter()
                    .map(|entry| match entry.window {
                        Some(window) => format!(
                            "{} [{:.3}..{:.3}s]",
                            entry.path.display(),
                            window.start_ns as f64 / 1e9,
                            window.end_ns as f64 / 1e9
                        ),
                        None => entry.path.to_string_lossy().to_string(),
                    })
                    .collect()
            };

        if let Some(name) = output_name {
            // Specific output requested
            if let Some(gid) = self.output_groups.get(&name) {
                if let Some(q) = self.group_queues.get(gid) {
                    return to_strings(&q.history);
                }
            }
            if let Some(orch) = self.outputs.get(&name) {
                if let Some(q) = &orch.queue {
                    return to_strings(&q.history);
                }
                // If orch exists but no queue (synchronized?), check shared
                if self.shared_queue.is_some() {
                    if let Some(q) = &self.shared_queue {
                        return to_strings(&q.history);
                    }
                }
            }
        } else {
            // General request
            if let Some(q) = &self.shared_queue {
                return to_strings(&q.history);
            }
            let mut histories = Vec::new();
            let mut groups: Vec<_> = self.group_queues.iter().collect();
            groups.sort_by_key(|(name, _)| *name);
            for (_, queue) in groups {
                histories.extend(to_strings(&queue.history));
            }
            let mut outputs: Vec<_> = self.outputs.iter().collect();
            outputs.sort_by_key(|(name, _)| *name);
            for (_, output) in outputs {
                if let Some(queue) = &output.queue {
                    histories.extend(to_strings(&queue.history));
                }
            }
            return histories;
        }
        history
    }
}

#[cfg(test)]
#[path = "monitor_manager/tests.rs"]
mod tests;

#[path = "monitor_manager/selection.rs"]
mod selection;
