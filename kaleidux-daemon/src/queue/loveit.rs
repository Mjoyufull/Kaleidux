//! Weighted selection using historical picks, display ratings and media profiles.

use super::{ContentType, SmartQueue};
use chrono::{DateTime, Utc};
use rand::Rng;
use std::{cmp::Ordering, collections::HashSet, path::PathBuf};

impl SmartQueue {
    pub(super) fn pick_loveit_excluding(&mut self, excluded: &HashSet<PathBuf>) -> Option<PathBuf> {
        let mut rng = rand::thread_rng();
        let now = Utc::now();
        let requested_type = self.choose_cycle_content_type(&mut rng);
        self.reservoir_weighted_path(excluded, Some(requested_type), now, &mut rng)
            .or_else(|| self.reservoir_weighted_path(excluded, None, now, &mut rng))
    }

    fn reservoir_weighted_path<R: Rng + ?Sized>(
        &self,
        excluded: &HashSet<PathBuf>,
        requested_type: Option<ContentType>,
        now: DateTime<Utc>,
        rng: &mut R,
    ) -> Option<PathBuf> {
        let mut selected = None;
        let mut total_weight = 0.0_f64;
        let taste = self.cache.taste.read();
        let previous_palette = self
            .history
            .back()
            .and_then(|entry| taste.records.get(&entry.path))
            .and_then(|record| record.media.as_ref())
            .and_then(|media| media.palette);
        let policy = taste.policy;
        let exploration = rng.gen_range(0.0..1.0);
        let least_end = policy.favorite_chance + policy.least_used_chance;
        let palette = if (least_end..least_end + policy.palette_chance).contains(&exploration) {
            previous_palette
        } else {
            None
        };
        let hue_first = rng.gen_bool(policy.hue_chance);
        for path in &self.pool {
            if excluded.contains(path.as_path())
                || requested_type.is_some_and(|kind| self.cached_content_type(path) != Some(kind))
            {
                continue;
            }
            let mut weight = (f64::from(self.loveit_weight_for_path(path, now, &taste))
                * self.excerpt_weight(path))
            .max(0.0);
            if weight == 0.0 {
                continue;
            }
            let rating = taste
                .group_rating(path, &self.preference_outputs)
                .unwrap_or_else(|| {
                    self.stats
                        .files
                        .peek(path)
                        .map_or(1.0, |stat| stat.love_multiplier.max(1.0))
                });
            if exploration < policy.favorite_chance && rating > 1.0 {
                weight *= 3.0;
            } else if (policy.favorite_chance..least_end).contains(&exploration) {
                let count = self.stats.files.peek(path).map_or(0, |stat| stat.count);
                weight *= 3.0 / (1.0 + f64::from(count));
            } else if let Some(previous) = palette
                && let Some(candidate) = taste
                    .records
                    .get(path)
                    .and_then(|record| record.media.as_ref())
                    .and_then(|media| media.palette)
            {
                let light = f64::from(previous[0].abs_diff(candidate[0])) / 255.0;
                let hue = (i32::from(candidate[1]) - i32::from(previous[1]) - 21).rem_euclid(256);
                let hue = f64::from(hue.min(256 - hue)) / 128.0;
                let chroma = f64::from(previous[2].min(candidate[2])) / 255.0;
                let distance = if hue_first {
                    light * 0.35 + hue * chroma
                } else {
                    light + hue * chroma * 0.25
                };
                weight *= 1.0 + 2.0 * (-distance * 5.0).exp();
            }
            total_weight += weight;
            if rng.gen_range(0.0..total_weight) < weight {
                selected = Some(path.clone());
            }
        }
        selected
    }

    fn loveit_weight_for_path(
        &self,
        path: &PathBuf,
        now: DateTime<Utc>,
        taste: &crate::cache::taste::TasteStore,
    ) -> f32 {
        let stat = self.stats.files.peek(path).cloned().unwrap_or_default();

        let manual = taste
            .records
            .get(path)
            .map_or(0, |record| record.manual_count);
        let automatic = stat.count.saturating_sub(manual);
        let count_score = 100.0 / (automatic as f32 + 1.0);
        let recency_factor = if let Some(last) = stat.last_seen {
            let hours_since = now.signed_duration_since(last).num_hours() as f32;
            (hours_since / 24.0).clamp(1.0, 10.0)
        } else {
            10.0
        };
        let love_weight = if stat.love_multiplier > 0.0 {
            stat.love_multiplier
        } else {
            1.0
        };

        count_score
            * recency_factor
            * taste
                .group_rating(path, &self.preference_outputs)
                .unwrap_or(love_weight)
            * taste.preference_weight(path, &self.preference_outputs, now.timestamp())
    }

    pub(super) fn peek_loveit_images(&self, limit: usize) -> Vec<PathBuf> {
        let now = Utc::now();
        let taste = self.cache.taste.read();
        let mut weighted_images: Vec<(PathBuf, f32)> = Vec::with_capacity(limit);
        for path in &self.pool {
            if self.cached_content_type(path) != Some(ContentType::Image) {
                continue;
            }
            let candidate = (path.clone(), self.loveit_weight_for_path(path, now, &taste));
            if candidate.1 <= 0.0 {
                continue;
            }
            let position = weighted_images
                .binary_search_by(|existing| compare_weighted_paths(existing, &candidate))
                .unwrap_or_else(|position| position);
            if position < limit {
                weighted_images.insert(position, candidate);
                if weighted_images.len() > limit {
                    weighted_images.pop();
                }
            }
        }
        weighted_images
            .into_iter()
            .map(|(path, _weight)| path)
            .collect()
    }
}

fn compare_weighted_paths(left: &(PathBuf, f32), right: &(PathBuf, f32)) -> Ordering {
    right
        .1
        .total_cmp(&left.1)
        .then_with(|| left.0.cmp(&right.0))
}
