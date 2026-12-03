use super::{ContentType, SmartQueue};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

impl SmartQueue {
    /// Look up a path's ContentType from the in-memory cache first.
    /// On a cache miss this falls back to `Self::get_content_type(path)`, which
    /// may open and read the file to detect its media type.
    pub(super) fn cached_content_type(&self, path: &Path) -> Option<ContentType> {
        self.content_type_cache
            .get(path)
            .copied()
            .or_else(|| self.root_index.content_type(path))
            .or_else(|| Self::get_content_type(path))
    }

    pub(super) fn sync_root_index_if_needed(&mut self) {
        let snapshot = self.root_index.snapshot();
        if snapshot.generation == self.root_generation {
            return;
        }
        let next_path = self.pool.get(self.current_index).cloned();
        let playlist = self
            .active_playlist
            .as_ref()
            .and_then(|name| self.stats.playlists.get(name));
        let blacklist = super::BlacklistIdentity::new(&self.stats.blacklist);
        let mut content_types: std::collections::HashMap<_, _> = snapshot
            .entries
            .iter()
            .filter(|entry| {
                entry.content_type.supported_at(&entry.path) && !blacklist.contains(&entry.path)
            })
            .map(|entry| (entry.path.clone(), entry.content_type))
            .collect();
        self.pool = if let Some(playlist) = playlist {
            playlist
                .paths
                .iter()
                .filter(|path| {
                    if path.starts_with(&self.root_path) {
                        return content_types.contains_key(*path);
                    }
                    // A directory refresh knows nothing about external
                    // playlist entries. Keep their existing types and leave
                    // uncached entries to normal selection.
                    if self.stats.blacklist.contains(*path) {
                        return false;
                    }
                    if let Some(kind) = self.content_type_cache.get(*path).copied() {
                        if !kind.supported_at(path) {
                            return false;
                        }
                        content_types.insert((*path).clone(), kind);
                    }
                    true
                })
                .cloned()
                .collect()
        } else if self.active_playlist.is_none() {
            content_types.keys().cloned().collect()
        } else {
            Vec::new()
        };
        self.content_type_cache = content_types;
        self.root_generation = snapshot.generation;
        self.selected_images.retain(|path| {
            (path.is_file() || crate::media_source::MediaSource::is_virtual(path))
                && !blacklist.contains(path)
        });
        for path in &self.selected_images {
            if !self.pool.contains(path) {
                self.pool.push(path.clone());
                self.content_type_cache.insert(
                    path.clone(),
                    Self::get_content_type(path).unwrap_or(ContentType::Image),
                );
            }
        }
        self.pool.sort();
        self.current_index = next_path
            .and_then(|path| self.pool.iter().position(|entry| entry == &path))
            .unwrap_or_else(|| self.current_index.min(self.pool.len().saturating_sub(1)));
        self.planned_sequential_type = None;
    }

    /// Apply incremental pool events from the filesystem watcher
    pub fn apply_pool_events(&mut self, events: Vec<crate::cache::PoolEvent>) {
        use crate::cache::PoolEvent;

        self.sync_root_index_if_needed();

        let mut added = 0usize;
        let mut removed = 0usize;
        let mut root_changes = Vec::new();
        let mut cache_updates = Vec::new();
        let active_playlist_paths = self.active_playlist.as_ref().and_then(|name| {
            self.stats.playlists.get(name).map(|playlist| {
                playlist
                    .paths
                    .iter()
                    .cloned()
                    .collect::<std::collections::HashSet<_>>()
            })
        });

        for event in events {
            let playlist_changed = match &event {
                PoolEvent::Added(path) | PoolEvent::Removed(path) | PoolEvent::Modified(path) => {
                    path.starts_with(&self.root_path) && super::advanced_sources::is_list(path)
                }
                PoolEvent::Rescan(_) => false,
            };
            if playlist_changed {
                self.schedule_root_rescan();
                continue;
            }
            match event {
                PoolEvent::Added(path) => {
                    if !path.starts_with(&self.root_path) {
                        continue;
                    }
                    let content_type = if crate::runtime::layer_rules::is_depth_sidecar(&path)
                        || self.stats.blacklist.contains(&path)
                    {
                        None
                    } else {
                        Self::get_content_type(&path)
                    };
                    root_changes.push((path.clone(), content_type));
                    if active_playlist_paths
                        .as_ref()
                        .is_some_and(|paths| !paths.contains(&path))
                    {
                        continue;
                    }
                    // Only add if it's a supported media file and not blacklisted
                    if let Some(ct) = content_type {
                        if !self.pool.contains(&path) {
                            self.pool.push(path.clone());
                            self.content_type_cache.insert(path.clone(), ct);
                            added += 1;

                            // Update cache metadata
                            if let Ok(meta) = std::fs::metadata(&path) {
                                let modified = meta
                                    .modified()
                                    .ok()
                                    .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                    .unwrap_or_default();
                                let now_secs = SystemTime::now()
                                    .duration_since(UNIX_EPOCH)
                                    .map(|d| d.as_secs())
                                    .unwrap_or(0);
                                cache_updates.push((
                                    path.clone(),
                                    crate::cache::FileMetadata {
                                        mtime: modified.as_secs(),
                                        mtime_nanos: modified.subsec_nanos(),
                                        size: meta.len(),
                                        content_type: match ct {
                                            ContentType::Image => 0,
                                            ContentType::Video => 1,
                                        },
                                        discovered_at: now_secs,
                                    },
                                ));
                            }
                        }
                    }
                }
                PoolEvent::Removed(path) => {
                    self.excerpt_plans.remove(&path);
                    self.selected_images.retain(|selected| selected != &path);
                    if !path.starts_with(&self.root_path) {
                        continue;
                    }
                    root_changes.push((path.clone(), None));
                    let before = self.pool.len();
                    self.pool.retain(|p| p != &path);
                    if self.pool.len() < before {
                        removed += 1;
                        self.content_type_cache.remove(&path);
                        // Clamp current_index if it's now out of bounds
                        if !self.pool.is_empty() {
                            self.current_index = self.current_index.min(self.pool.len() - 1);
                        }
                    }
                }
                PoolEvent::Modified(path) => {
                    self.excerpt_plans.remove(&path);
                    if !path.starts_with(&self.root_path) {
                        continue;
                    }
                    let content_type = if crate::runtime::layer_rules::is_depth_sidecar(&path)
                        || self.stats.blacklist.contains(&path)
                    {
                        None
                    } else {
                        Self::get_content_type(&path)
                    };
                    root_changes.push((path.clone(), content_type));
                    if active_playlist_paths
                        .as_ref()
                        .is_some_and(|paths| !paths.contains(&path))
                    {
                        continue;
                    }
                    // File content may have changed — re-check if it's still valid media
                    if let Some(ct) = content_type {
                        if !self.pool.contains(&path) && !self.stats.blacklist.contains(&path) {
                            self.pool.push(path.clone());
                            added += 1;
                        }
                        self.content_type_cache.insert(path.clone(), ct);
                        // Still valid, cache metadata was already invalidated by the watcher
                        if let Ok(meta) = std::fs::metadata(&path) {
                            let modified = meta
                                .modified()
                                .ok()
                                .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
                                .unwrap_or_default();
                            let now_secs = SystemTime::now()
                                .duration_since(UNIX_EPOCH)
                                .map(|d| d.as_secs())
                                .unwrap_or(0);
                            cache_updates.push((
                                path.clone(),
                                crate::cache::FileMetadata {
                                    mtime: modified.as_secs(),
                                    mtime_nanos: modified.subsec_nanos(),
                                    size: meta.len(),
                                    content_type: match ct {
                                        ContentType::Image => 0,
                                        ContentType::Video => 1,
                                    },
                                    discovered_at: now_secs,
                                },
                            ));
                        }
                    } else {
                        // No longer valid media, remove from pool
                        let before = self.pool.len();
                        self.pool.retain(|p| p != &path);
                        self.content_type_cache.remove(&path);
                        if self.pool.len() < before {
                            removed += 1;
                        }

                        // Clamp index to avoid panics if we removed the last item
                        self.current_index =
                            self.current_index.min(self.pool.len().saturating_sub(1));
                    }
                }
                PoolEvent::Rescan(root) => {
                    if root != self.root_path {
                        continue;
                    }
                    self.schedule_root_rescan();
                }
            }
        }

        if let Err(error) = self.cache.batch_set_file_metadata(&cache_updates) {
            tracing::warn!("[QUEUE] Failed to batch-update watcher metadata: {error}");
        }

        if added > 0 || removed > 0 {
            self.pool.sort();
            self.current_index = self.current_index.min(self.pool.len().saturating_sub(1));
            self.planned_sequential_type = None;
            // Update the cached pool
            if self.active_playlist.is_none() {
                let _ = self.cache.set_cached_pool(&self.root_path, &self.pool);
            }
            tracing::info!(
                "[QUEUE] Pool updated: +{} added, -{} removed, {} total",
                added,
                removed,
                self.pool.len()
            );
        }
        if !root_changes.is_empty() {
            self.root_index.apply_changes(&root_changes);
            self.sync_root_index_if_needed();
        }
    }

    fn schedule_root_rescan(&self) {
        Self::schedule_root_rescan_for(
            self.root_index.clone(),
            self.root_path.clone(),
            self.cache.clone(),
        );
    }

    pub(crate) fn schedule_root_rescan_for(
        index: std::sync::Arc<super::media_index::RootMediaIndex>,
        root: std::path::PathBuf,
        cache: std::sync::Arc<crate::cache::FileCache>,
    ) {
        let Some(mut generation) = index.request_rescan() else {
            return;
        };
        tokio::spawn(async move {
            loop {
                let scan_root = root.clone();
                let scan_cache = cache.clone();
                let scan_index = index.clone();
                let handle = crate::background::spawn_blocking_tracked_wait(
                    crate::background::BackgroundWorkKind::QueueDiscovery,
                    move || {
                        Self::discover_content_into_index(
                            &scan_root,
                            &Default::default(),
                            scan_cache,
                            None,
                            &scan_index,
                        )
                    },
                )
                .await;
                let Some(handle) = handle else {
                    return;
                };
                match handle.await {
                    Ok(Ok(_)) => {}
                    result => {
                        tracing::warn!("[QUEUE] Rescan failed for {}: {result:?}", root.display())
                    }
                }
                // Discovery publishes the owner's snapshot, whether shared or
                // private. Events during a scan request one rerun.
                let Some(next) = index.finish_rescan(generation) else {
                    break;
                };
                generation = next;
            }
        });
    }
}
