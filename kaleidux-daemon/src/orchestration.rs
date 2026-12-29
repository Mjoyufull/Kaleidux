use anyhow::{Context, Result};
use regex::Regex;
use serde::Deserialize;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum MonitorBehavior {
    #[default]
    Independent,
    Synchronized,
    Grouped(Vec<Vec<String>>),
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum SortingStrategy {
    #[default]
    Loveit,
    Random,
    Ascending,
    Descending,
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum PerformanceProfile {
    Quality,
    #[default]
    Balanced,
    LowPower,
    Debug,
}

#[derive(Debug, Clone, Copy, Deserialize, Default, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum VideoFpsProfile {
    Low,
    Medium,
    High,
    #[default]
    Unlimited,
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct OutputConfig {
    pub path: Option<PathBuf>,
    #[serde(with = "humantime_serde", default = "default_duration")]
    pub duration: Duration,
    #[serde(default = "default_video_ratio")]
    pub video_ratio: u8,
    pub transition: crate::shaders::Transition,
    #[serde(default = "default_transition_time")]
    pub transition_time: u32,
    /// Advance incoming video while its transition plays.
    #[serde(default = "default_true")]
    pub play_during_transition: bool,
    pub smooth_loop: Option<SmoothLoop>,
    pub gif_speed: f32,
    pub gif_loop: bool,
    #[serde(default = "default_volume")]
    pub volume: u8,
    #[serde(default)]
    pub web_volume: u8,
    #[serde(default)]
    pub web_interactive: bool,
    #[serde(default = "default_canvas_max_size")]
    pub canvas_max_size: [u32; 2],
    #[serde(default)]
    pub sorting: SortingStrategy,
    #[serde(default = "default_layer")]
    pub layer: Layer,
    pub default_playlist: Option<String>,
    #[serde(default)]
    pub performance: PerformanceProfile,
    pub video_fps: VideoFpsProfile,
    #[serde(default)]
    pub frame_latency: Option<u32>,
    /// On Wayland, pace steady video through compositor frame callbacks so an
    /// occluded background naturally holds its current frame.
    #[serde(default)]
    pub pause_on_fullscreen: bool,
    #[serde(default = "default_true")]
    pub long_video_excerpts: bool,
    #[serde(default)]
    pub margin: [u32; 4],
    #[serde(default)]
    pub tile: bool,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case", deny_unknown_fields)]
pub struct SmoothLoop {
    /// Milliseconds. Zero disables a setting inherited from another section.
    #[serde(default = "default_loop_duration")]
    pub duration_ms: u32,
    #[serde(
        default,
        deserialize_with = "transition_config::deserialize_optional_transition"
    )]
    pub transition: Option<crate::shaders::Transition>,
    pub reveal_map: Option<PathBuf>,
    #[serde(skip)]
    pub(crate) prepared_map: Option<Arc<crate::renderer::RevealMap>>,
}

fn default_loop_duration() -> u32 {
    450
}

#[derive(Debug, Clone, Deserialize, Default, PartialEq)]
#[serde(rename_all = "kebab-case")]
pub enum Layer {
    #[default]
    Background,
    Bottom,
    Top,
    Overlay,
}

impl From<Layer> for smithay_client_toolkit::shell::wlr_layer::Layer {
    fn from(l: Layer) -> Self {
        match l {
            Layer::Background => smithay_client_toolkit::shell::wlr_layer::Layer::Background,
            Layer::Bottom => smithay_client_toolkit::shell::wlr_layer::Layer::Bottom,
            Layer::Top => smithay_client_toolkit::shell::wlr_layer::Layer::Top,
            Layer::Overlay => smithay_client_toolkit::shell::wlr_layer::Layer::Overlay,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_layer() -> Layer {
    Layer::Background
}

fn default_duration() -> Duration {
    Duration::from_secs(300)
}

fn default_video_ratio() -> u8 {
    50
}

fn default_transition_time() -> u32 {
    1000
}

fn default_volume() -> u8 {
    100
}

#[derive(Debug, Clone, Deserialize, Default)]
pub struct Config {
    #[serde(default)]
    pub global: GlobalConfig,
    #[serde(default)]
    pub any: PartialOutputConfig,
    #[serde(flatten)]
    pub outputs: HashMap<String, PartialOutputConfig>,
    #[serde(skip)]
    regex_outputs: Vec<RegexOutputOverride>,
}

#[derive(Debug, Clone)]
struct RegexOutputOverride {
    regex: Regex,
    config: PartialOutputConfig,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub struct GlobalConfig {
    /// Default command target; omitted or "auto" selects the largest active output.
    pub main_monitor: Option<String>,
    /// Show a clickable heart over the active wallpaper. Defaults on.
    pub love_heart: Option<bool>,
    /// Love morph center in output-relative coordinates, with the origin at top left.
    pub love_heart_position: Option<[f32; 2]>,
    pub love_heart_animate_on_show: Option<bool>,
    #[serde(default)]
    pub(crate) loveit: crate::cache::taste::TastePolicy,
    #[serde(default)]
    pub desktop_audio: bool,
    pub(crate) battery: Option<crate::runtime::battery::BatteryPolicy>,
    pub desktop_audio_source: Option<String>,
    #[serde(default)]
    pub(crate) layer_rules: Vec<crate::runtime::layer_rules::LayerRule>,
    #[serde(default)]
    pub monitor_behavior: MonitorBehavior,
    #[serde(default)]
    pub span: bool,
    #[serde(default)]
    pub _custom_transitions: bool,
    pub video_ratio: Option<u8>,
    pub transition_time: Option<u32>,
    pub play_during_transition: Option<bool>,
    pub smooth_loop: Option<SmoothLoop>,
    pub gif_speed: Option<f32>,
    pub gif_loop: Option<bool>,
    pub volume: Option<u8>,
    pub web_volume: Option<u8>,
    pub web_interactive: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_canvas_max_size")]
    pub canvas_max_size: Option<[u32; 2]>,
    pub script_path: Option<PathBuf>,
    pub sorting: Option<SortingStrategy>,
    /// How often to tick Rhai scripts (in seconds), default 1
    #[serde(
        default = "default_script_tick_interval",
        deserialize_with = "deserialize_script_tick_interval"
    )]
    pub script_tick_interval: u64,
    pub default_playlist: Option<String>,
    pub performance: Option<PerformanceProfile>,
    pub video_fps: Option<VideoFpsProfile>,
    pub frame_latency: Option<u32>,
    pub pause_on_fullscreen: Option<bool>,
    pub long_video_excerpts: Option<bool>,
    pub margin: Option<[u32; 4]>,
    pub tile: Option<bool>,
}

pub(crate) fn default_canvas_max_size() -> [u32; 2] {
    [1920, 1080]
}

fn deserialize_canvas_max_size<'de, D>(deserializer: D) -> Result<Option<[u32; 2]>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let size = <Option<[u32; 2]>>::deserialize(deserializer)?;
    if size.is_some_and(|size| size.iter().any(|axis| !(1..=4096).contains(axis))) {
        return Err(serde::de::Error::custom(
            "canvas-max-size dimensions must be in 1..=4096",
        ));
    }
    Ok(size)
}

fn default_script_tick_interval() -> u64 {
    1
}

fn deserialize_script_tick_interval<'de, D>(deserializer: D) -> Result<u64, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let interval = u64::deserialize(deserializer)?;
    if interval == 0 {
        return Err(serde::de::Error::custom(
            "script-tick-interval must be at least one second",
        ));
    }
    Ok(interval)
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            main_monitor: None,
            love_heart: None,
            love_heart_position: None,
            love_heart_animate_on_show: None,
            loveit: Default::default(),
            desktop_audio: false,
            battery: None,
            desktop_audio_source: None,
            layer_rules: Vec::new(),
            monitor_behavior: MonitorBehavior::default(),
            span: false,
            _custom_transitions: false,
            video_ratio: None,
            transition_time: None,
            play_during_transition: None,
            smooth_loop: None,
            gif_speed: None,
            gif_loop: None,
            volume: None,
            web_volume: None,
            web_interactive: None,
            canvas_max_size: None,
            script_path: None,
            sorting: None,
            script_tick_interval: default_script_tick_interval(),
            default_playlist: None,
            performance: None,
            video_fps: None,
            frame_latency: None,
            pause_on_fullscreen: None,
            long_video_excerpts: None,
            margin: None,
            tile: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Default)]
#[serde(rename_all = "kebab-case")]
pub struct PartialOutputConfig {
    pub path: Option<PathBuf>,
    #[serde(with = "humantime_serde", default)]
    pub duration: Option<Duration>,
    pub video_ratio: Option<u8>,
    #[serde(
        default,
        deserialize_with = "transition_config::deserialize_optional_transition"
    )]
    pub transition: Option<crate::shaders::Transition>,
    pub transition_time: Option<u32>,
    pub play_during_transition: Option<bool>,
    pub smooth_loop: Option<SmoothLoop>,
    pub gif_speed: Option<f32>,
    pub gif_loop: Option<bool>,
    pub volume: Option<u8>,
    pub web_volume: Option<u8>,
    pub web_interactive: Option<bool>,
    #[serde(default, deserialize_with = "deserialize_canvas_max_size")]
    pub canvas_max_size: Option<[u32; 2]>,
    pub sorting: Option<SortingStrategy>,
    pub layer: Option<Layer>,
    pub default_playlist: Option<String>,
    pub performance: Option<PerformanceProfile>,
    pub video_fps: Option<VideoFpsProfile>,
    pub frame_latency: Option<u32>,
    pub pause_on_fullscreen: Option<bool>,
    pub long_video_excerpts: Option<bool>,
    pub margin: Option<[u32; 4]>,
    pub tile: Option<bool>,
}

impl Config {
    fn compile_regex_outputs(
        outputs: &HashMap<String, PartialOutputConfig>,
    ) -> Vec<RegexOutputOverride> {
        let mut regex_outputs: Vec<_> = outputs
            .iter()
            .filter_map(|(key, config)| {
                key.strip_prefix("re:")
                    .map(|pattern| (key.clone(), pattern.to_string(), config.clone()))
            })
            .collect();
        regex_outputs.sort_by(|left, right| left.0.cmp(&right.0));

        regex_outputs
            .into_iter()
            .filter_map(|(key, pattern, config)| match Regex::new(&pattern) {
                Ok(regex) => Some(RegexOutputOverride { regex, config }),
                Err(e) => {
                    tracing::warn!(
                        "[CONFIG] Ignoring invalid regex output override [{}]: {}",
                        key,
                        e
                    );
                    None
                }
            })
            .collect()
    }

    fn matching_regex_output(&self, description: &str) -> Option<PartialOutputConfig> {
        if let Some(entry) = self
            .regex_outputs
            .iter()
            .find(|entry| entry.regex.is_match(description))
        {
            return Some(entry.config.clone());
        }

        if self.regex_outputs.is_empty() {
            return Self::compile_regex_outputs(&self.outputs)
                .into_iter()
                .find(|entry| entry.regex.is_match(description))
                .map(|entry| entry.config);
        }

        None
    }

    pub(crate) fn from_parts(
        mut global: GlobalConfig,
        any: PartialOutputConfig,
        outputs: HashMap<String, PartialOutputConfig>,
    ) -> Self {
        if global.span {
            global.monitor_behavior = MonitorBehavior::Synchronized;
        }
        let regex_outputs = Self::compile_regex_outputs(&outputs);
        Self {
            global,
            any,
            outputs,
            regex_outputs,
        }
    }

    pub(crate) fn parse_str(content: &str) -> Result<Self> {
        let table: toml::Table =
            toml::from_str(content).with_context(|| "Failed to parse config TOML")?;

        let mut global: GlobalConfig = if let Some(v) = table.get("global") {
            v.clone()
                .try_into()
                .with_context(|| "Failed to parse [global] config section")?
        } else {
            GlobalConfig::default()
        };

        global.loveit.validate()?;
        for rule in &mut global.layer_rules {
            if let Ok(relative) = rule.path.strip_prefix("~")
                && let Some(home) = dirs::home_dir()
            {
                rule.path = home.join(relative);
            }
            anyhow::ensure!(
                rule.path.is_absolute(),
                "Wallpaper layer rule paths must be absolute"
            );
        }

        let any: PartialOutputConfig = if let Some(v) = table.get("any") {
            v.clone()
                .try_into()
                .with_context(|| "Failed to parse [any] config section")?
        } else {
            PartialOutputConfig::default()
        };

        let mut outputs = HashMap::new();
        let mut config_errors = Vec::new();
        for (key, value) in &table {
            if key != "global" && key != "any" {
                match value.clone().try_into::<PartialOutputConfig>() {
                    Ok(cfg) => {
                        outputs.insert(key.clone(), cfg);
                    }
                    Err(e) => {
                        let error_msg =
                            format!("Failed to parse output config for [{}]: {}", key, e);
                        tracing::error!("{}", error_msg);
                        config_errors.push(error_msg);
                    }
                }
            }
        }

        if !config_errors.is_empty() {
            tracing::warn!(
                "{} output configuration section(s) had errors and were skipped",
                config_errors.len()
            );
        }

        tracing::info!("Loaded config with {} output overrides", outputs.len());
        Ok(Self::from_parts(global, any, outputs))
    }

    pub async fn load() -> Result<Self> {
        let config_dir = dirs::config_dir()
            .context("Failed to get config directory")?
            .join("kaleidux");
        let config_path = config_dir.join("config.toml");

        if !config_path.exists() {
            tracing::warn!("No config file found at {:?}, using defaults", config_path);
            return Ok(Self::default());
        }

        let content = tokio::fs::read_to_string(&config_path)
            .await
            .with_context(|| format!("Failed to read config file: {:?}", config_path))?;

        let directory = config_path
            .parent()
            .expect("config has a directory")
            .to_owned();
        tokio::task::spawn_blocking(move || {
            let mut config = Self::parse_str(&content)?;
            config.prepare_loop_maps(&directory)?;
            Ok(config)
        })
        .await
        .context("Configuration worker failed")?
    }

    fn prepare_loop_maps(&mut self, directory: &Path) -> Result<()> {
        let mut maps = HashMap::new();
        for setting in self
            .global
            .smooth_loop
            .iter_mut()
            .chain(self.any.smooth_loop.iter_mut())
            .chain(
                self.outputs
                    .values_mut()
                    .filter_map(|output| output.smooth_loop.as_mut()),
            )
            .chain(
                self.regex_outputs
                    .iter_mut()
                    .filter_map(|output| output.config.smooth_loop.as_mut()),
            )
        {
            let Some(path) = setting
                .reveal_map
                .as_ref()
                .filter(|_| setting.duration_ms != 0)
            else {
                continue;
            };
            let path = path
                .strip_prefix("~")
                .ok()
                .and_then(|relative| dirs::home_dir().map(|home| home.join(relative)))
                .unwrap_or_else(|| directory.join(path));
            let map = match maps.entry(path) {
                std::collections::hash_map::Entry::Occupied(entry) => entry.into_mut(),
                std::collections::hash_map::Entry::Vacant(entry) => {
                    let map = crate::renderer::RevealMap::load_png(entry.key())
                        .context("Loading smooth-loop reveal map")?;
                    entry.insert(Arc::new(map))
                }
            };
            setting.prepared_map = Some(map.clone());
        }
        Ok(())
    }

    pub fn get_config_for_output(&self, name: &str, description: &str) -> OutputConfig {
        // 1. Start with global defaults
        let mut final_config = PartialOutputConfig {
            path: None,
            duration: None,
            video_ratio: self.global.video_ratio,
            transition: None,
            transition_time: self.global.transition_time,
            play_during_transition: self.global.play_during_transition,
            smooth_loop: self.global.smooth_loop.clone(),
            gif_speed: self.global.gif_speed,
            gif_loop: self.global.gif_loop,
            volume: self.global.volume,
            web_volume: self.global.web_volume,
            web_interactive: self.global.web_interactive,
            canvas_max_size: self.global.canvas_max_size,
            sorting: self.global.sorting,
            layer: None,
            default_playlist: self.global.default_playlist.clone(),
            performance: self.global.performance,
            video_fps: self.global.video_fps,
            frame_latency: self.global.frame_latency,
            pause_on_fullscreen: self.global.pause_on_fullscreen,
            long_video_excerpts: self.global.long_video_excerpts,
            margin: self.global.margin,
            tile: self.global.tile,
        };

        // 2. Merge [any] fallback
        final_config.merge(&self.any);

        // 3. Exact output names override regex matches.
        let matched = self
            .outputs
            .get(name)
            .cloned()
            .or_else(|| self.matching_regex_output(description));

        if let Some(output_val) = matched {
            final_config.merge(&output_val);
        }

        final_config.into_output_config()
    }
}

impl PartialOutputConfig {
    fn merge(&mut self, other: &Self) {
        if other.margin.is_some() {
            self.margin = other.margin;
        }
        if other.tile.is_some() {
            self.tile = other.tile;
        }
        if other.long_video_excerpts.is_some() {
            self.long_video_excerpts = other.long_video_excerpts;
        }
        if other.path.is_some() {
            self.path = other.path.clone();
        }
        if other.duration.is_some() {
            self.duration = other.duration;
        }
        if other.video_ratio.is_some() {
            self.video_ratio = other.video_ratio;
        }
        if other.transition.is_some() {
            self.transition = other.transition.clone();
        }
        if other.transition_time.is_some() {
            self.transition_time = other.transition_time;
        }
        if other.gif_speed.is_some() {
            self.gif_speed = other.gif_speed;
        }
        if other.gif_loop.is_some() {
            self.gif_loop = other.gif_loop;
        }
        if other.play_during_transition.is_some() {
            self.play_during_transition = other.play_during_transition;
        }
        if other.smooth_loop.is_some() {
            self.smooth_loop = other.smooth_loop.clone();
        }
        if other.volume.is_some() {
            self.volume = other.volume;
        }
        self.web_volume = other.web_volume.or(self.web_volume);
        self.web_interactive = other.web_interactive.or(self.web_interactive);
        self.canvas_max_size = other.canvas_max_size.or(self.canvas_max_size);
        if other.sorting.is_some() {
            self.sorting = other.sorting;
        }
        if other.layer.is_some() {
            self.layer = other.layer.clone();
        }
        if other.default_playlist.is_some() {
            self.default_playlist = other.default_playlist.clone();
        }
        if other.performance.is_some() {
            self.performance = other.performance;
        }
        if other.video_fps.is_some() {
            self.video_fps = other.video_fps;
        }
        if other.frame_latency.is_some() {
            self.frame_latency = other.frame_latency;
        }
        if other.pause_on_fullscreen.is_some() {
            self.pause_on_fullscreen = other.pause_on_fullscreen;
        }
    }

    fn into_output_config(self) -> OutputConfig {
        let performance = self.performance.unwrap_or_default();
        OutputConfig {
            path: self.path,
            duration: self.duration.unwrap_or_else(default_duration),
            video_ratio: self.video_ratio.unwrap_or(50),
            transition: self.transition.unwrap_or(crate::shaders::Transition::Fade),
            transition_time: self.transition_time.unwrap_or(1000),
            play_during_transition: self.play_during_transition.unwrap_or(true),
            smooth_loop: self.smooth_loop.filter(|setting| setting.duration_ms > 0),
            gif_speed: self
                .gif_speed
                .filter(|speed| speed.is_finite())
                .unwrap_or(1.0)
                .clamp(0.1, 8.0),
            gif_loop: self.gif_loop.unwrap_or(true),
            volume: self.volume.unwrap_or(100),
            web_volume: self.web_volume.unwrap_or(0).min(100),
            web_interactive: self.web_interactive.unwrap_or(false),
            canvas_max_size: self.canvas_max_size.unwrap_or_else(default_canvas_max_size),
            sorting: self.sorting.unwrap_or_default(),
            layer: self.layer.unwrap_or_default(),
            default_playlist: self.default_playlist,
            performance,
            video_fps: self.video_fps.unwrap_or(match performance {
                PerformanceProfile::LowPower => VideoFpsProfile::Low,
                PerformanceProfile::Quality
                | PerformanceProfile::Balanced
                | PerformanceProfile::Debug => VideoFpsProfile::Unlimited,
            }),
            frame_latency: self.frame_latency.or(match performance {
                PerformanceProfile::LowPower => Some(1),
                PerformanceProfile::Quality => Some(2),
                PerformanceProfile::Balanced | PerformanceProfile::Debug => None,
            }),
            pause_on_fullscreen: self.pause_on_fullscreen.unwrap_or(false),
            long_video_excerpts: self.long_video_excerpts.unwrap_or(true),
            margin: self.margin.unwrap_or_default(),
            tile: self.tile.unwrap_or(false),
        }
    }
}

mod transition_config;

#[cfg(test)]
mod tests;
