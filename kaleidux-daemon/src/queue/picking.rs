use super::{ContentType, SmartQueue};
use rand::Rng;
use std::collections::HashSet;
use std::path::PathBuf;
use std::sync::LazyLock;

static EMPTY_EXCLUSIONS: LazyLock<HashSet<PathBuf>> = LazyLock::new(HashSet::new);

impl SmartQueue {
    /// Put an explicitly selected image ahead of random selection and forward history.
    pub(crate) fn enqueue_selected_image(&mut self, path: PathBuf) {
        self.sync_root_index_if_needed();
        if super::BlacklistIdentity::new(&self.stats.blacklist).contains(&path) {
            return;
        }
        self.explicit_selection = Some(path.clone());
        self.selected_images.retain(|selected| selected != &path);
        self.selected_images.push_back(path.clone());
        while self.selected_images.len() > 50 {
            self.selected_images.pop_front();
        }
        if !self.pool.contains(&path) {
            let position = self.current_index.min(self.pool.len());
            self.pool.insert(position, path.clone());
        }
        if let Some(kind) = Self::get_content_type(&path) {
            self.content_type_cache.insert(path.clone(), kind);
        }
        self.forward_history.clear();
        self.forward_history.push_front(path.into());
    }

    #[inline]
    pub fn pick_next(&mut self) -> Option<PathBuf> {
        self.pick_next_excluding(&EMPTY_EXCLUSIONS)
    }

    pub fn pick_next_excluding(&mut self, excluded: &HashSet<PathBuf>) -> Option<PathBuf> {
        self.sync_root_index_if_needed();
        let hard_dislikes = self.hard_exclusions();
        self.explicit_selection = None;
        let combined;
        let excluded = if hard_dislikes.is_empty() {
            excluded
        } else {
            combined = excluded.union(&hard_dislikes).cloned().collect();
            &combined
        };
        if self.pool.is_empty() {
            return None;
        }

        self.forward_history
            .retain(|entry| self.pool.contains(&entry.path));
        // Cross-output exclusions are temporary; don't destroy browser-style
        // forward history merely because another output is showing an entry.
        if let Some(position) = self
            .forward_history
            .iter()
            .position(|entry| !excluded.contains(&entry.path))
        {
            let entry = self
                .forward_history
                .remove(position)
                .expect("position exists");
            let path = entry.path.clone();
            let index = self
                .pool
                .iter()
                .position(|candidate| candidate == &path)
                .expect("retained pool entry");
            if matches!(
                self.strategy,
                crate::orchestration::SortingStrategy::Ascending
                    | crate::orchestration::SortingStrategy::Descending
            ) {
                let descending = matches!(
                    self.strategy,
                    crate::orchestration::SortingStrategy::Descending
                );
                self.current_index = if entry.window.is_some() && self.has_remaining_excerpts(&path)
                {
                    index
                } else {
                    self.advance_index(index, descending)
                };
            }
            self.record_entry(entry);
            return Some(path);
        }

        let picked = match self.strategy {
            crate::orchestration::SortingStrategy::Loveit => self.pick_loveit_excluding(excluded),
            crate::orchestration::SortingStrategy::Random => self.pick_random_excluding(excluded),
            crate::orchestration::SortingStrategy::Ascending => {
                self.pick_sequential_excluding(false, excluded)
            }
            crate::orchestration::SortingStrategy::Descending => {
                self.pick_sequential_excluding(true, excluded)
            }
        };

        if let Some(ref p) = picked {
            self.record_pick(p);
        }

        picked
    }

    fn hard_exclusions(&self) -> HashSet<PathBuf> {
        let taste = self.cache.taste.read();
        taste
            .hard_dislikes
            .iter()
            .filter(|path| {
                self.explicit_selection.as_ref() != Some(*path)
                    && taste.group_rating(path, &self.preference_outputs) == Some(0.0)
            })
            .cloned()
            .collect()
    }

    /// Get the next content path without consuming it (for pre-buffering)
    pub fn peek_next(&self) -> Option<(PathBuf, ContentType)> {
        let excluded = self.hard_exclusions();
        if let Some(path) = self
            .forward_history
            .iter()
            .find(|entry| self.pool.contains(&entry.path) && !excluded.contains(&entry.path))
        {
            return self
                .cached_content_type(&path.path)
                .map(|kind| (path.path.clone(), kind));
        }

        // For sequential strategies, we can peek at the next index
        match self.strategy {
            crate::orchestration::SortingStrategy::Ascending
            | crate::orchestration::SortingStrategy::Descending => {
                let descending = matches!(
                    self.strategy,
                    crate::orchestration::SortingStrategy::Descending
                );
                let planned_type = self.planned_sequential_type.or_else(|| {
                    self.pool
                        .get(self.current_index)
                        .and_then(|path| self.cached_content_type(path))
                });
                if let Some(content_type) = planned_type {
                    if let Some(path) =
                        self.peek_sequential_for_type(descending, content_type, &excluded)
                    {
                        return Some((path, content_type));
                    }
                    if let Some(path) =
                        self.peek_sequential_for_type(descending, content_type.other(), &excluded)
                    {
                        return Some((path, content_type.other()));
                    }
                }
            }
            _ => {
                // For Random/Loveit, can't predict next easily without pre-rolling
            }
        }
        None
    }

    /// Return a bounded list of upcoming image candidates without mutating queue state.
    ///
    /// For sequential queues this walks the future pool order directly, which is good
    /// enough for prefetch even when video/image ratio may insert videos between them.
    /// For Loveit, this returns the highest-weight image candidates under the current
    /// recency/loveit model. Random remains intentionally conservative.
    pub fn peek_upcoming_images(&self, limit: usize) -> Vec<PathBuf> {
        if limit == 0 || self.pool.is_empty() {
            return Vec::new();
        }

        let excluded = self.hard_exclusions();
        let mut forward: Vec<_> = self
            .forward_history
            .iter()
            .filter(|path| {
                self.pool.contains(&path.path)
                    && !excluded.contains(&path.path)
                    && self.cached_content_type(&path.path) == Some(ContentType::Image)
            })
            .take(limit)
            .map(|entry| entry.path.clone())
            .collect();
        let candidates = match self.strategy {
            crate::orchestration::SortingStrategy::Ascending
            | crate::orchestration::SortingStrategy::Descending => {
                let descending = matches!(
                    self.strategy,
                    crate::orchestration::SortingStrategy::Descending
                );
                let mut idx = self.current_index.min(self.pool.len().saturating_sub(1));
                let mut seen = HashSet::new();
                let mut upcoming = Vec::with_capacity(limit.min(self.pool.len()));

                for _ in 0..self.pool.len() {
                    let candidate = &self.pool[idx];
                    if matches!(
                        self.cached_content_type(candidate),
                        Some(ContentType::Image)
                    ) && !excluded.contains(candidate)
                        && seen.insert(candidate.clone())
                    {
                        upcoming.push(candidate.clone());
                        if upcoming.len() >= limit {
                            break;
                        }
                    }
                    idx = self.advance_index(idx, descending);
                }

                upcoming
            }
            crate::orchestration::SortingStrategy::Loveit => self.peek_loveit_images(limit),
            crate::orchestration::SortingStrategy::Random => self
                .peek_next()
                .filter(|(_, content_type)| *content_type == ContentType::Image)
                .map(|(path, _)| vec![path])
                .unwrap_or_default(),
        };
        for path in candidates {
            if forward.len() >= limit {
                break;
            }
            if !forward.contains(&path) {
                forward.push(path);
            }
        }
        forward
    }

    #[inline]
    pub fn pick_prev(&mut self) -> Option<PathBuf> {
        self.sync_root_index_if_needed();
        if self.pool.is_empty() {
            return None;
        }

        let picked = match self.strategy {
            crate::orchestration::SortingStrategy::Ascending
            | crate::orchestration::SortingStrategy::Descending => {
                let descending = matches!(
                    self.strategy,
                    crate::orchestration::SortingStrategy::Descending
                );
                let mut history_previous = None;
                let mut recorded_current = false;
                if !self.history.is_empty() {
                    if let Some(current) = self.history.pop_back()
                        && self.pool.contains(&current.path)
                    {
                        self.push_forward_history(current);
                        recorded_current = true;
                    }
                    while let Some(previous) = self.history.back().cloned() {
                        if let Some(previous_index) = self
                            .pool
                            .iter()
                            .position(|candidate| candidate == &previous.path)
                        {
                            self.current_index = self.advance_index(previous_index, descending);
                            history_previous = Some(previous.path);
                            break;
                        }
                        self.history.pop_back();
                    }
                }
                history_previous.or_else(|| {
                    let current = self.advance_index(self.current_index, !descending);
                    if !recorded_current {
                        if let Some(path) = self.pool.get(current).cloned() {
                            self.push_forward_history(path.into());
                        }
                    }
                    let previous = self.advance_index(current, !descending);
                    self.current_index = current;
                    self.pool.get(previous).cloned()
                })
            }
            _ => {
                // For non-sequential, use history
                if self.history.len() > 1 {
                    if let Some(current) = self.history.pop_back() {
                        self.push_forward_history(current);
                    }
                    self.history.back().map(|entry| entry.path.clone())
                } else {
                    None
                }
            }
        };

        if let Some(ref p) = picked {
            self.update_stats(p);
        }

        picked
    }

    fn record_pick(&mut self, path: &std::path::Path) {
        let entry = self.next_entry(path);
        self.record_entry(entry);
    }

    fn record_entry(&mut self, entry: super::QueueEntry) {
        self.update_stats(&entry.path);
        if self.history.back() != Some(&entry) {
            self.history.push_back(entry);
            if self.history.len() > 50 {
                self.history.pop_front();
            }
        }
    }

    fn push_forward_history(&mut self, entry: super::QueueEntry) {
        if self.forward_history.front() != Some(&entry) {
            self.forward_history.push_front(entry);
            if self.forward_history.len() > 50 {
                self.forward_history.pop_back();
            }
        }
    }

    fn pick_random_excluding(&mut self, excluded: &HashSet<PathBuf>) -> Option<PathBuf> {
        let mut rng = rand::thread_rng();
        let requested_type = self.choose_cycle_content_type(&mut rng);
        self.reservoir_random_path(excluded, Some(requested_type), &mut rng)
            .or_else(|| self.reservoir_random_path(excluded, None, &mut rng))
    }

    fn pick_sequential_excluding(
        &mut self,
        descending: bool,
        excluded: &HashSet<PathBuf>,
    ) -> Option<PathBuf> {
        if self.pool.is_empty() {
            return None;
        }

        let mut rng = rand::thread_rng();
        let requested_type = self
            .planned_sequential_type
            .take()
            .unwrap_or_else(|| self.choose_cycle_content_type(&mut rng));
        let picked = self
            .pick_sequential_for_type_excluding(descending, requested_type, excluded)
            .or_else(|| {
                self.pick_sequential_for_type_excluding(
                    descending,
                    requested_type.other(),
                    excluded,
                )
            })
            .or_else(|| self.pick_sequential_raw_excluding(descending, excluded));
        self.planned_sequential_type = Some(self.choose_cycle_content_type(&mut rng));
        picked
    }

    fn reservoir_random_path<R: Rng + ?Sized>(
        &self,
        excluded: &HashSet<PathBuf>,
        requested_type: Option<ContentType>,
        rng: &mut R,
    ) -> Option<PathBuf> {
        let mut selected = None;
        let mut eligible = 0_u64;
        for path in &self.pool {
            if excluded.contains(path.as_path())
                || requested_type.is_some_and(|kind| self.cached_content_type(path) != Some(kind))
            {
                continue;
            }
            let weight = self.excerpt_weight(path) as u64;
            eligible += weight;
            if rng.gen_range(0..eligible) < weight {
                selected = Some(path.clone());
            }
        }
        selected
    }

    pub(super) fn choose_cycle_content_type<R: Rng + ?Sized>(&self, rng: &mut R) -> ContentType {
        if rng.gen_range(0..100) < self.video_ratio {
            ContentType::Video
        } else {
            ContentType::Image
        }
    }

    fn peek_sequential_for_type(
        &self,
        descending: bool,
        requested_type: ContentType,
        excluded: &HashSet<PathBuf>,
    ) -> Option<PathBuf> {
        let idx = self.find_next_index_of_type_excluding(
            self.current_index,
            descending,
            requested_type,
            excluded,
        )?;
        self.pool.get(idx).cloned()
    }

    fn pick_sequential_for_type_excluding(
        &mut self,
        descending: bool,
        requested_type: ContentType,
        excluded: &HashSet<PathBuf>,
    ) -> Option<PathBuf> {
        let idx = self.find_next_index_of_type_excluding(
            self.current_index,
            descending,
            requested_type,
            excluded,
        )?;
        let picked = self.pool.get(idx).cloned();
        self.current_index = self.advance_index(idx, descending);
        picked
    }

    fn pick_sequential_raw_excluding(
        &mut self,
        descending: bool,
        excluded: &HashSet<PathBuf>,
    ) -> Option<PathBuf> {
        if self.pool.is_empty() {
            return None;
        }

        let start_idx = self.current_index.min(self.pool.len().saturating_sub(1));
        let mut idx = start_idx;
        let mut picked = None;
        for _ in 0..self.pool.len() {
            let candidate = &self.pool[idx];
            if !excluded.contains(candidate.as_path()) {
                picked = Some(candidate.clone());
                break;
            }
            idx = self.advance_index(idx, descending);
        }
        let picked = picked?;
        self.current_index = self.advance_index(idx, descending);
        Some(picked)
    }

    fn advance_index(&self, idx: usize, descending: bool) -> usize {
        if self.pool.is_empty() {
            return 0;
        }

        if descending {
            if idx == 0 {
                self.pool.len() - 1
            } else {
                idx - 1
            }
        } else {
            (idx + 1) % self.pool.len()
        }
    }

    fn find_next_index_of_type_excluding(
        &self,
        start_idx: usize,
        descending: bool,
        requested_type: ContentType,
        excluded: &HashSet<PathBuf>,
    ) -> Option<usize> {
        if self.pool.is_empty() {
            return None;
        }

        let pool_len = self.pool.len();
        let mut idx = start_idx.min(pool_len.saturating_sub(1));
        for _ in 0..pool_len {
            let path = &self.pool[idx];
            if !excluded.contains(path.as_path())
                && self.cached_content_type(path) == Some(requested_type)
            {
                return Some(idx);
            }
            idx = self.advance_index(idx, descending);
        }
        None
    }
}
