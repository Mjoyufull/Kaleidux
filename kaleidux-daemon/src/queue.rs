use crate::cache::FileCache;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

/// Stats capacity for LRU eviction — entries beyond this are auto-evicted
pub(crate) const STATS_LRU_CAP: usize = 5000;

pub(crate) struct BlacklistIdentity<'a> {
    paths: &'a std::collections::HashSet<PathBuf>,
    resolved: std::collections::HashSet<PathBuf>,
}

impl<'a> BlacklistIdentity<'a> {
    pub(crate) fn new(paths: &'a std::collections::HashSet<PathBuf>) -> Self {
        Self {
            paths,
            resolved: paths
                .iter()
                .filter_map(|path| path.canonicalize().ok())
                .collect(),
        }
    }

    pub(crate) fn contains(&self, path: &std::path::Path) -> bool {
        self.paths.contains(path)
            || (!self.resolved.is_empty()
                && path
                    .canonicalize()
                    .is_ok_and(|resolved| self.resolved.contains(&resolved)))
    }
}

#[derive(Debug, Clone)]
pub struct LoveitData {
    pub files: lru::LruCache<PathBuf, FileStats>,
    pub playlists: HashMap<String, Playlist>,
    pub blacklist: std::collections::HashSet<PathBuf>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Playlist {
    pub paths: Vec<PathBuf>,
    pub strategy: crate::orchestration::SortingStrategy,
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_true() -> bool {
    true
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct FileStats {
    pub count: u32,
    pub last_seen: Option<DateTime<Utc>>,
    pub love_multiplier: f32, // 1.0 = normal, 2.0 = double chance, etc.
}

#[derive(Clone)]
pub struct SmartQueue {
    pub pool: Vec<PathBuf>,
    pub stats: LoveitData,
    pub video_ratio: u8,
    pub strategy: crate::orchestration::SortingStrategy,
    pub current_index: usize,
    planned_sequential_type: Option<ContentType>,
    pub history: VecDeque<QueueEntry>,
    forward_history: VecDeque<QueueEntry>,
    pub(crate) preference_outputs: Vec<String>,
    explicit_excerpt_lengths: HashMap<PathBuf, u64>,
    excerpt_length_ns: Option<u64>,
    excerpt_plans: HashMap<PathBuf, excerpts::ExcerptPlan>,
    explicit_selection: Option<PathBuf>,
    selected_images: VecDeque<PathBuf>,
    pub root_path: PathBuf,
    pub active_playlist: Option<String>,
    pub cache: Arc<FileCache>,
    pending_stats_updates: HashMap<PathBuf, FileStats>,
    // In-memory cache of content types to avoid file I/O on every pick (P-01)
    content_type_cache: HashMap<PathBuf, ContentType>,
    root_index: Arc<media_index::RootMediaIndex>,
    root_generation: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ContentType {
    Image,
    Video,
}

impl ContentType {
    fn supported(self) -> bool {
        self == Self::Image
            || cfg!(any(
                feature = "backend-ffmpeg",
                feature = "backend-mpv",
                feature = "backend-appsink"
            ))
    }

    fn supported_at(self, path: &std::path::Path) -> bool {
        self.supported()
            || (cfg!(feature = "wallpaper-web") && crate::video::is_web_path(path))
            || crate::scene::uses_workshop_renderer(path)
    }

    fn other(self) -> Self {
        match self {
            Self::Image => Self::Video,
            Self::Video => Self::Image,
        }
    }
}

mod advanced_sources;
mod discovery;
mod excerpts;
pub use excerpts::QueueEntry;
mod filesystem_scan;
mod loveit;
pub(crate) mod media_index;
mod picking;
mod pool_events;
#[path = "queue/rescan.rs"]
mod rescan;
mod stats;

#[cfg(test)]
#[path = "queue/tests.rs"]
mod tests;

#[path = "queue/media_probe.rs"]
mod media_probe;
