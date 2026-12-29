//! Durable user preferences and compact media metadata, independent of playback statistics.

use super::{Database, FileCache, ReadableTable, TableDefinition, path_from_redb_key};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
};

pub(super) const TABLE: TableDefinition<&[u8], &[u8]> = TableDefinition::new("wallpaper_taste_v1");

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(default, rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct TastePolicy {
    pub palette_chance: f64,
    pub hue_chance: f64,
    pub favorite_chance: f64,
    pub least_used_chance: f64,
    pub display_matching: bool,
    pub quality_boost: f32,
    pub manual_strength: f32,
}

impl Default for TastePolicy {
    fn default() -> Self {
        Self {
            palette_chance: 0.632,
            hue_chance: 0.74,
            favorite_chance: 0.12,
            least_used_chance: 0.10,
            display_matching: true,
            quality_boost: 0.4,
            manual_strength: 1.0,
        }
    }
}

impl TastePolicy {
    pub(crate) fn validate(self) -> Result<()> {
        anyhow::ensure!(
            [
                self.palette_chance,
                self.hue_chance,
                self.favorite_chance,
                self.least_used_chance
            ]
            .into_iter()
            .all(|chance| (0.0..=1.0).contains(&chance))
                && self.palette_chance + self.favorite_chance + self.least_used_chance <= 1.0,
            "Loveit chances must be 0–1 and the selection modes must sum to at most 1"
        );
        anyhow::ensure!(
            (0.0..=4.0).contains(&self.quality_boost)
                && (0.0..=10.0).contains(&self.manual_strength),
            "Loveit quality boost must be 0–4 and manual strength 0–10"
        );
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub(crate) struct DisplayProfile {
    pub name: String,
    pub width: u32,
    pub height: u32,
    pub ppi: Option<f32>,
}

impl DisplayProfile {
    fn distance(&self, other: &Self) -> f32 {
        let width = (self.width.max(1) as f32 / other.width.max(1) as f32).ln();
        let height = (self.height.max(1) as f32 / other.height.max(1) as f32).ln();
        let density = self
            .ppi
            .zip(other.ppi)
            .map_or(0.0, |(a, b)| (a / b).ln().abs());
        (width - height).abs() * 2.0 + width.abs() + height.abs() + density
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct MediaProfile {
    pub width: u32,
    pub height: u32,
    pub bitrate: u64,
    pub palette: Option<[u8; 3]>,
    pub size: u64,
    pub modified: u64,
    pub modified_nanos: u32,
    pub palette_seconds: Option<u8>,
}

impl MediaProfile {
    fn quality(&self, display: &DisplayProfile, boost: f32) -> f32 {
        let width = self.width as f32 / display.width.max(1) as f32;
        let height = self.height as f32 / display.height.max(1) as f32;
        let coverage = width.min(height).clamp(0.0, 1.0);
        let aspect = (width.max(0.001) / height.max(0.001)).ln().abs();
        // Bitrate per pixel is a rough quality signal, kept secondary to geometry.
        let bitrate = if self.bitrate == 0 {
            1.0
        } else {
            (self.bitrate as f32 / (self.width.max(1) as f32 * self.height.max(1) as f32) / 4.0)
                .clamp(0.25, 1.0)
        };
        let similarity = (-aspect).exp();
        let resolution = coverage.max(0.25).powi(2);
        resolution * (0.65 + 0.35 * similarity) * (1.0 + boost * coverage * similarity * bitrate)
    }
}

#[derive(Clone, Default, Serialize, Deserialize)]
pub(crate) struct Taste {
    pub ratings: Vec<(DisplayProfile, f32)>,
    pub manual_count: u32,
    pub last_manual: i64,
    pub media: Option<MediaProfile>,
}

#[derive(Default)]
pub(crate) struct TasteStore {
    pub records: HashMap<PathBuf, Taste>,
    pub hard_dislikes: HashSet<PathBuf>,
    pub displays: HashMap<String, DisplayProfile>,
    pub policy: TastePolicy,
}

impl TasteStore {
    pub(super) fn load(db: &Database) -> Result<Self> {
        let read = db.begin_read()?;
        let table = read.open_table(TABLE)?;
        let mut records = HashMap::new();
        let mut hard_dislikes = HashSet::new();
        for entry in table.iter()? {
            let (key, value) = entry?;
            if let Some(path) = path_from_redb_key(key.value()) {
                match postcard::from_bytes::<Taste>(value.value()) {
                    Ok(record) => {
                        if record.ratings.iter().any(|(_, value)| *value == 0.0) {
                            hard_dislikes.insert(path.clone());
                        }
                        records.insert(path, record);
                    }
                    Err(error) => tracing::warn!("Invalid wallpaper taste record: {error}"),
                }
            }
        }
        Ok(Self {
            records,
            hard_dislikes,
            displays: HashMap::new(),
            policy: TastePolicy::default(),
        })
    }

    pub(crate) fn rating(&self, path: &Path, output: Option<&str>) -> Option<f32> {
        let taste = self.records.get(path)?;
        let output = output?;
        if let Some((_, value)) = taste
            .ratings
            .iter()
            .find(|(profile, _)| profile.name == output)
        {
            return Some(*value);
        }
        let current = self.displays.get(output)?;
        taste
            .ratings
            .iter()
            .filter(|(profile, _)| !self.displays.contains_key(&profile.name))
            .filter(|(profile, _)| {
                self.displays
                    .values()
                    .min_by(|a, b| {
                        profile
                            .distance(a)
                            .total_cmp(&profile.distance(b))
                            .then_with(|| a.name.cmp(&b.name))
                    })
                    .is_some_and(|closest| closest.name == output)
            })
            .min_by(|(a, _), (b, _)| {
                a.distance(current)
                    .total_cmp(&b.distance(current))
                    .then_with(|| a.name.cmp(&b.name))
            })
            .map(|(_, rating)| *rating)
    }

    pub(crate) fn group_rating(&self, path: &Path, outputs: &[String]) -> Option<f32> {
        let mut sum = 0.0;
        let mut count = 0;
        for output in outputs {
            if let Some(rating) = self.rating(path, Some(output)) {
                if rating == 0.0 {
                    return Some(0.0);
                }
                sum += rating;
                count += 1;
            }
        }
        (count > 0).then(|| sum / count as f32)
    }

    pub(crate) fn preference_weight(&self, path: &Path, outputs: &[String], now: i64) -> f32 {
        let Some(taste) = self.records.get(path) else {
            return 1.0;
        };
        let hours = now.saturating_sub(taste.last_manual) / 3600;
        let recency = match hours {
            ..=0 => 4.0,
            1..=23 => 2.0,
            24..=167 => 1.0,
            _ => 0.5,
        };
        let frequency =
            1.0 + (taste.manual_count as f32).ln_1p() * recency * self.policy.manual_strength;
        let quality = taste
            .media
            .as_ref()
            .filter(|_| self.policy.display_matching)
            .map_or(1.0, |media| {
                // All displays sharing a queue must be able to cover the same source.
                outputs
                    .iter()
                    .filter_map(|name| self.displays.get(name))
                    .map(|display| media.quality(display, self.policy.quality_boost))
                    .min_by(f32::total_cmp)
                    .unwrap_or(1.0)
            });
        frequency * quality
    }
}

impl FileCache {
    pub(super) fn store_media_profiles(
        &self,
        profiles: Vec<(PathBuf, MediaProfile)>,
    ) -> Result<()> {
        if profiles.is_empty() {
            return Ok(());
        }
        let _writer = self.taste_writer.lock();
        let mut records = Vec::with_capacity(profiles.len());
        {
            let store = self.taste.read();
            for (path, profile) in profiles {
                let mut record = store.records.get(&path).cloned().unwrap_or_default();
                record.media = Some(profile);
                records.push((path, record));
            }
        }
        let write = self.db.begin_write()?;
        {
            let mut table = write.open_table(TABLE)?;
            for (path, record) in &records {
                let encoded = postcard::to_allocvec(record)?;
                table.insert(path.as_os_str().as_encoded_bytes(), encoded.as_slice())?;
            }
        }
        write.commit()?;
        self.taste.write().records.extend(records);
        Ok(())
    }

    pub(crate) fn update_taste(&self, path: &Path, change: impl FnOnce(&mut Taste)) -> Result<()> {
        let _writer = self.taste_writer.lock();
        let mut record = self
            .taste
            .read()
            .records
            .get(path)
            .cloned()
            .unwrap_or_default();
        change(&mut record);
        let encoded = postcard::to_allocvec(&record)?;
        let write = self.db.begin_write()?;
        {
            let mut table = write.open_table(TABLE)?;
            table.insert(path.as_os_str().as_encoded_bytes(), encoded.as_slice())?;
        }
        write.commit()?;
        let mut store = self.taste.write();
        if record.ratings.iter().any(|(_, value)| *value == 0.0) {
            if !store.hard_dislikes.contains(path) {
                store.hard_dislikes.insert(path.to_owned());
            }
        } else {
            store.hard_dislikes.remove(path);
        }
        store.records.insert(path.to_owned(), record);
        Ok(())
    }
}

#[cfg(test)]
#[path = "taste_tests.rs"]
mod tests;
