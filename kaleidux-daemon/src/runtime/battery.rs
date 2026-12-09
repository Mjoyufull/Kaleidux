//! Reads Linux system batteries and applies an independent playback inhibitor.

use super::commands::{pause_active_video_players, resume_active_video_players};
use crate::main_loop::MainLoopContext;
use crate::orchestration::VideoFpsProfile;
use kaleidux_common::PowerStatus;
use serde::Deserialize;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

const SAMPLE_INTERVAL: Duration = Duration::from_secs(5);

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub(crate) struct BatteryPolicy {
    #[serde(default)]
    pause_on_battery: bool,
    #[serde(default, deserialize_with = "percent")]
    pause_below: Option<u8>,
    #[serde(default)]
    video_fps: Option<VideoFpsProfile>,
}

fn percent<'de, D>(deserializer: D) -> Result<Option<u8>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let value = u8::deserialize(deserializer)?;
    if value > 100 {
        return Err(serde::de::Error::custom("pause-below must be 0–100"));
    }
    Ok(Some(value))
}

impl BatteryPolicy {
    fn pauses(self, status: PowerStatus, was_paused: bool) -> bool {
        if status.on_battery != Some(true) {
            return false;
        }
        self.pause_on_battery
            || self
                .pause_below
                .zip(status.battery_percent)
                .is_some_and(|(limit, charge)| {
                    let resume = if was_paused {
                        limit.saturating_add(2).min(100)
                    } else {
                        limit
                    };
                    charge < f64::from(resume)
                })
    }
}

pub(crate) struct BatteryMonitor {
    root: PathBuf,
    applied: Option<BatteryPolicy>,
    watch: bool,
    sample: PowerStatus,
    next: Option<Instant>,
}

impl Default for BatteryMonitor {
    fn default() -> Self {
        Self {
            root: std::env::var_os("KLD_POWER_SUPPLY_PATH")
                .map_or_else(|| PathBuf::from("/sys/class/power_supply"), PathBuf::from),
            applied: None,
            watch: false,
            sample: PowerStatus::default(),
            next: None,
        }
    }
}

impl BatteryMonitor {
    pub(crate) fn deadline(
        &self,
        policy: Option<BatteryPolicy>,
        watch: bool,
        now: Instant,
    ) -> Option<Instant> {
        if self.applied != policy || self.watch != watch {
            return Some(now);
        }
        self.next
    }

    fn update(
        &mut self,
        policy: Option<BatteryPolicy>,
        watch: bool,
        now: Instant,
        paused: bool,
    ) -> Option<bool> {
        if self
            .deadline(policy, watch, now)
            .is_none_or(|due| now < due)
        {
            return None;
        }
        self.applied = policy;
        self.watch = watch;
        let enabled = watch || policy.is_some();
        self.next = enabled.then_some(now + SAMPLE_INTERVAL);
        if enabled {
            self.sample = read_status(&self.root);
        }
        Some(policy.is_some_and(|policy| policy.pauses(self.sample, paused)))
    }

    pub(crate) fn status(&self) -> PowerStatus {
        read_status(&self.root)
    }
}

impl MainLoopContext {
    pub(crate) fn apply_battery_policy(&mut self, now: Instant) {
        let watch = self
            .renderers
            .values()
            .any(crate::renderer::Renderer::uses_battery);
        let pause = self.battery.update(
            self.monitor_manager.battery_policy(),
            watch,
            now,
            self.monitor_manager.battery_paused(),
        );
        if watch {
            for renderer in self
                .renderers
                .values_mut()
                .filter(|renderer| renderer.uses_battery())
            {
                renderer.apply_power(self.battery.sample);
            }
        }
        let Some(pause) = pause else {
            return;
        };
        let fps = self
            .monitor_manager
            .battery_policy()
            .filter(|_| self.battery.sample.on_battery == Some(true))
            .and_then(|policy| policy.video_fps)
            .and_then(crate::content::switch::default_max_publish_fps);
        crate::video::set_battery_publish_fps(fps);
        if !self.monitor_manager.set_battery_paused(pause) {
            return;
        }
        if pause {
            pause_active_video_players(&self.video_players, &self.pending_image_video_stops);
        } else {
            resume_active_video_players(
                &self.video_players,
                &self.pending_image_video_stops,
                self.display_power_suspended,
                &self.powered_off_outputs,
                &self.renderers,
            );
        }
    }
}

fn read_status(root: &Path) -> PowerStatus {
    let Ok(supplies) = std::fs::read_dir(root) else {
        return PowerStatus::default();
    };
    let mut battery_count = 0;
    let mut discharging = false;
    let mut online = None;
    let mut capacity_sum = 0.0;
    let mut capacity_count = 0;
    let mut energy = [0.0; 2];
    let mut energy_count = 0;
    for entry in supplies.flatten() {
        let Ok(data) = std::fs::read_to_string(entry.path().join("uevent")) else {
            continue;
        };
        let value = |name: &str| {
            data.lines()
                .filter_map(|line| line.split_once('='))
                .find_map(|(key, value)| {
                    (key.strip_prefix("POWER_SUPPLY_") == Some(name)).then_some(value)
                })
        };
        if value("SCOPE") == Some("Device") || value("PRESENT") == Some("0") {
            continue;
        }
        if value("TYPE") != Some("Battery") {
            if let Some(state) = value("ONLINE").and_then(|state| match state {
                "0" => Some(false),
                "1" => Some(true),
                _ => None,
            }) {
                online = Some(online.unwrap_or(false) || state);
            }
            continue;
        }
        battery_count += 1;
        discharging |= value("STATUS") == Some("Discharging");
        let number = |name| {
            value(name)
                .and_then(|text| text.parse::<u64>().ok())
                .map(|n| n as f64)
        };
        if let Some(capacity) = number("CAPACITY") {
            capacity_sum += capacity.clamp(0.0, 100.0);
            capacity_count += 1;
        }
        if let Some((now, full)) = number("ENERGY_NOW").zip(number("ENERGY_FULL"))
            && full > 0.0
        {
            energy[0] += now.min(full);
            energy[1] += full;
            energy_count += 1;
        }
    }
    PowerStatus {
        on_battery: (battery_count != 0).then(|| online.map_or(discharging, |plugged| !plugged)),
        battery_percent: if energy_count > 0 && energy_count == battery_count {
            Some(energy[0] * 100.0 / energy[1])
        } else if capacity_count > 0 {
            Some(capacity_sum / f64::from(capacity_count))
        } else {
            None
        },
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn low_battery_policy_holds_until_two_percent_above_threshold() {
        let policy = toml::from_str::<BatteryPolicy>("pause-below = 20").unwrap();
        let charged = |percent| PowerStatus {
            on_battery: Some(true),
            battery_percent: Some(percent),
        };
        assert!(policy.pauses(charged(19.0), false));
        assert!(!policy.pauses(charged(20.0), false));
        assert!(policy.pauses(charged(21.0), true));
        assert!(!policy.pauses(charged(22.0), true));
        assert!(!policy.pauses(
            PowerStatus {
                on_battery: Some(false),
                ..charged(10.0)
            },
            true
        ));
        assert!(toml::from_str::<BatteryPolicy>("pause-below = 101").is_err());
    }
}
