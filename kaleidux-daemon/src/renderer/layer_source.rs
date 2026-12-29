//! Reads bounded local layer sources and validates their ABI before rendering uses them.

use anyhow::{Context, Result};
use kaleidux_common::{
    LayerSelection, LayerStage, MAX_LAYERS_PER_STAGE, MAX_MORPHS_PER_OUTPUT, MorphGesture,
    MorphLayout,
};
use std::io::Read;
use std::path::Path;

const MAX_SHADER_BYTES: usize = 64 * 1024;
pub(crate) const MAX_LAYER_TEXTURE_BYTES: usize = 96 * 1024 * 1024;
const FRAME: &str = include_str!("../shaders/layers/frame.wgsl");
const UNIFORMS: &str = include_str!("../shaders/layers/uniforms.wgsl");
const SAMPLE: &str = include_str!("../shaders/layers/sample.wgsl");
pub(super) const HEART: &str = include_str!("../shaders/layers/heart.wgsl");

pub(crate) struct PreparedLayers {
    pub(crate) stage: LayerStage,
    pub(crate) fps: u16,
    pub(crate) shaders: Vec<PreparedLayer>,
    pub(crate) source: Option<String>,
    pub(crate) feedback: Option<super::layer_shadertoy::PreparedToy>,
    #[cfg(feature = "retroarch-shaders")]
    pub(crate) retro: Option<super::layer_retro::PreparedPreset>,
}

pub(crate) struct PreparedLayer {
    pub(crate) name: String,
    pub(super) source: String,
    pub(crate) fragment_only: bool,
    pub(crate) assets: [Option<image::RgbaImage>; 4],
    pub(crate) video: Option<super::layer_shadertoy::video::Clip>,
    pub(crate) rectangle: Option<[f32; 4]>,
    pub(crate) particle_count: u32,
    pub(crate) additive: bool,
    pub(super) actions: [Option<String>; 4],
    pub(super) track_pointer: bool,
    pub(super) track_audio: bool,
    pub(super) track_cursor: bool,
    pub(super) track_date: bool,
    pub(super) track_power: bool,
}

impl PreparedLayer {
    pub(crate) fn texture_bytes(&self) -> usize {
        self.assets
            .iter()
            .flatten()
            .map(|asset| asset.as_raw().len())
            .sum::<usize>()
            + self
                .video
                .as_ref()
                .map_or(0, super::layer_shadertoy::video::Clip::bytes)
    }
}

impl PreparedLayers {
    pub(crate) fn is_empty(&self) -> bool {
        self.shaders.is_empty() && self.feedback.is_none()
    }

    pub(crate) fn stage(&self) -> LayerStage {
        self.stage
    }

    /// Read and validate sources on a bounded worker before sending the IPC command.
    pub(crate) async fn load(
        selection: &LayerSelection,
        detect_screen_shader: bool,
    ) -> Result<Self> {
        anyhow::ensure!(
            selection.stage != LayerStage::Wallpaper || selection.layers.len() <= 1,
            "Choose one shader wallpaper",
        );
        let limit = layer_limit(selection.stage);
        anyhow::ensure!(
            selection.layers.len() <= limit,
            "This stage supports at most {limit} layers"
        );
        anyhow::ensure!(
            selection.stage == LayerStage::Morph
                || (selection.group.is_none()
                    && selection.layout.is_none()
                    && selection.presentation == Default::default()),
            "Groups and automatic layouts apply to morphs"
        );
        anyhow::ensure!(
            selection.presentation.enter_ms <= 1000,
            "Morph entry animation exceeds one second"
        );
        anyhow::ensure!(
            selection.presentation.order == 0 || selection.group.is_some(),
            "Morph order requires a named group"
        );
        anyhow::ensure!(
            selection.presentation.surface.is_none() || selection.group.is_some(),
            "A separate surface requires a named morph group"
        );
        if let Some(group) = &selection.group {
            anyhow::ensure!(
                short_identifier(group),
                "Morph group must be a short identifier"
            );
        }
        if selection.layers.is_empty() {
            return Ok(Self {
                stage: selection.stage,
                fps: 0,
                shaders: Vec::new(),
                source: None,
                feedback: None,
                #[cfg(feature = "retroarch-shaders")]
                retro: None,
            });
        }
        let selection = selection.clone();
        crate::background::spawn_blocking_tracked_wait(
            crate::background::BackgroundWorkKind::RendererInit,
            move || Self::read_and_validate(selection, detect_screen_shader),
        )
        .await
        .context("Renderer workers are shutting down")?
        .await
        .context("Layer preparation did not complete")?
    }

    fn read_and_validate(
        mut selection: LayerSelection,
        detect_screen_shader: bool,
    ) -> Result<Self> {
        if detect_screen_shader
            && selection.stage == LayerStage::Wallpaper
            && let Some(path) = selection.layers.first().map(Path::new)
            && is_fragment_file(path)
            && super::layer_glsl::uses_screen_texture(&read_shader(path)?)
        {
            selection.stage = LayerStage::Filter;
            selection.fps = 0;
        }
        if selection.stage == LayerStage::Wallpaper
            && let Some(source) = selection.layers.first()
            && super::layer_shadertoy::is_manifest(Path::new(source))
        {
            return Ok(Self {
                stage: selection.stage,
                fps: selection.fps,
                shaders: Vec::new(),
                source: Some(source.clone()),
                feedback: Some(super::layer_shadertoy::load(Path::new(source))?),
                #[cfg(feature = "retroarch-shaders")]
                retro: None,
            });
        }
        if selection.stage == LayerStage::Wallpaper
            && let Some(source) = selection.layers.first()
            && crate::scene::is_scene(Path::new(source))
        {
            return crate::scene::open(Path::new(source));
        }
        if selection.stage == LayerStage::Filter
            && let Some(path) = selection.layers.iter().map(Path::new).find(|path| {
                path.extension()
                    .is_some_and(|extension| extension == "slangp")
            })
        {
            anyhow::ensure!(
                selection.layers.len() == 1,
                "Choose a Slang preset on its own"
            );
            #[cfg(feature = "retroarch-shaders")]
            return super::layer_retro::prepare(path, selection.fps);
            #[cfg(not(feature = "retroarch-shaders"))]
            {
                let _ = path;
                anyhow::bail!("This build does not include retroarch-shaders");
            }
        }
        let mut shaders = Vec::new();
        let cells = selection
            .layout
            .as_ref()
            .map(|layout| layout_cells(layout, selection.layers.len()))
            .transpose()?;
        for (index, name) in selection.layers.iter().enumerate() {
            let path = Path::new(name);
            if selection.stage == LayerStage::Filter
                && path.extension().is_some_and(|ext| ext == "glslp")
            {
                let simple = preset_paths(path).and_then(|paths| {
                    paths
                        .into_iter()
                        .map(|pass| prepare_layer(selection.stage, &pass.to_string_lossy()))
                        .collect::<Result<Vec<_>>>()
                });
                match simple {
                    Ok(passes) => shaders.extend(passes),
                    #[cfg(feature = "retroarch-shaders")]
                    Err(_) if selection.layers.len() == 1 => {
                        return super::layer_retro::prepare(path, selection.fps);
                    }
                    Err(error) => return Err(error),
                }
            } else {
                shaders.push(
                    prepare_layer_in(
                        selection.stage,
                        name,
                        cells.as_ref().map(|cells| cells[index]),
                    )
                    .with_context(|| format!("Invalid layer {name:?}"))?,
                );
            }
            anyhow::ensure!(
                shaders.len() <= layer_limit(selection.stage),
                "Too many shader passes"
            );
            anyhow::ensure!(
                shaders
                    .iter()
                    .map(PreparedLayer::texture_bytes)
                    .sum::<usize>()
                    <= MAX_LAYER_TEXTURE_BYTES,
                "Shader textures exceed 96 MiB"
            );
        }
        if selection.stage == LayerStage::Filter {
            anyhow::ensure!(
                shaders
                    .iter()
                    .filter(|layer| layer.assets[0].is_some())
                    .count()
                    <= 1,
                "Only one depth map may appear in a shader stack"
            );
        }
        if let Some(surface) = selection.presentation.surface {
            anyhow::ensure!(
                shaders.iter().all(|layer| !layer.additive),
                "Additive morphs need the composed wallpaper surface"
            );
            if let Some(edge) = surface.panel {
                use kaleidux_common::MorphPanelEdge::*;
                let [x, y, w, h] =
                    super::layers::surface_bounds(shaders.iter().map(|layer| layer.rectangle));
                let at = |a: f32, b: f32| (a - b).abs() < 0.0001;
                let valid = match edge {
                    Top => at(x, 0.0) && at(w, 1.0) && at(y, 0.0) && h < 1.0,
                    Bottom => at(x, 0.0) && at(w, 1.0) && at(y + h, 1.0) && h < 1.0,
                    Left => at(y, 0.0) && at(h, 1.0) && at(x, 0.0) && w < 1.0,
                    Right => at(y, 0.0) && at(h, 1.0) && at(x + w, 1.0) && w < 1.0,
                };
                anyhow::ensure!(valid, "Panel bounds must span the requested output edge");
            }
        }
        Ok(Self {
            stage: selection.stage,
            fps: selection.fps,
            shaders,
            feedback: None,
            #[cfg(feature = "retroarch-shaders")]
            retro: None,
            source: selection.layers.first().map(|name| {
                name.split_once('|')
                    .map_or(name.as_str(), |(path, _)| path)
                    .to_owned()
            }),
        })
    }
}

pub(crate) fn prepare_layer(stage: LayerStage, spec: &str) -> Result<PreparedLayer> {
    prepare_layer_in(stage, spec, None)
}

fn prepare_layer_in(
    stage: LayerStage,
    spec: &str,
    layout_rectangle: Option<[f32; 4]>,
) -> Result<PreparedLayer> {
    let (name, options) = spec.split_once('|').unwrap_or((spec, ""));
    let shader_path = Path::new(name);
    let fragment_only = !["text=", "image=", "parallax="]
        .iter()
        .any(|prefix| name.starts_with(prefix))
        && is_fragment_file(shader_path);
    let mut assets = [None, None, None, None];
    let mut rectangle = layout_rectangle;
    let mut additive = false;
    let mut actions = [None, None, None, None];
    let cursor_effect = stage == LayerStage::Filter
        && (matches!(name, "pan" | "auto-pan" | "parallax") || name.starts_with("parallax="));
    let mut track_pointer = cursor_effect || (stage == LayerStage::Morph && name == "pointer");
    let mut intensity = 0.7f32;
    let mut font = None;
    let mut colour = "#ffffff";
    let mut bitmap_fit = None;
    let mut bitmap_align = 1u32;
    let mut bitmap_radius = 0.0f32;
    let mut bitmap_sweep = [0.0; 4];
    let mut supersample = stage == LayerStage::Morph && !fragment_only;
    let glass = stage == LayerStage::Morph && name.starts_with("glass-");
    let mut glass_tint = [1.0; 4];
    let mut glass_opacity = 1.0f32;
    let weather = matches!(
        (stage, name),
        (
            LayerStage::Morph,
            "drizzle" | "rain" | "downpour" | "storm" | "snow" | "blizzard" | "fog" | "clouds"
        ) | (LayerStage::Filter, "rain-glass")
    );
    let mut weather_wind = 0.25f32;
    let mut weather_gust = 0.25f32;
    let mut weather_load = 0.22f32;
    let mut snow_pool = true;
    for option in options.split('|').filter(|option| !option.is_empty()) {
        let (key, value) = option
            .split_once('=')
            .context("Expected layer option key=value")?;
        match key {
            "aa" if stage != LayerStage::Filter && !fragment_only => {
                supersample = match value {
                    "off" => false,
                    "4x" => true,
                    _ => anyhow::bail!("Use aa=off or aa=4x"),
                };
            }
            "pool" if stage == LayerStage::Morph && matches!(name, "snow" | "blizzard") => {
                snow_pool = value.parse().context("Use pool=true or pool=false")?;
            }
            "rect" if stage == LayerStage::Morph => rectangle = Some(parse_rectangle(value)?),
            "blend" if stage != LayerStage::Filter => {
                additive = match value {
                    "alpha" => false,
                    "additive" => true,
                    _ => anyhow::bail!("Use blend=alpha or blend=additive"),
                };
            }
            "pointer" => {
                track_pointer = value.parse().context("Use pointer=true or pointer=false")?
            }
            "intensity" if cursor_effect => {
                intensity = value.parse().context("Use an intensity between 0 and 1")?;
                anyhow::ensure!(
                    (0.0..=1.0).contains(&intensity),
                    "Use an intensity between 0 and 1"
                );
            }
            "wind" | "gust" | "load" if weather => {
                let amount = value
                    .parse::<f32>()
                    .context("Weather values must be numbers")?;
                let limit = if key == "wind" { -1.0 } else { 0.0 };
                anyhow::ensure!(
                    (limit..=1.0).contains(&amount),
                    "Weather {key} must be in {limit}..=1"
                );
                match key {
                    "wind" => weather_wind = amount,
                    "gust" => weather_gust = amount,
                    _ => weather_load = amount,
                }
            }
            "action" | "secondary" | "scroll-up" | "scroll-down" if stage == LayerStage::Morph => {
                anyhow::ensure!(
                    short_identifier(value),
                    "Morph action must be a short identifier"
                );
                let gesture = match key {
                    "secondary" => MorphGesture::Secondary,
                    "scroll-up" => MorphGesture::ScrollUp,
                    "scroll-down" => MorphGesture::ScrollDown,
                    _ => MorphGesture::Primary,
                };
                actions[gesture.index()] = Some(value.to_owned());
            }
            "font" if stage == LayerStage::Morph => font = Some(value),
            "colour" | "color" if stage == LayerStage::Morph => colour = value,
            "tint" if glass => glass_tint = linear_colour(value)?,
            "opacity" if glass => {
                glass_opacity = value.parse().context("Use an opacity between 0 and 1")?;
                anyhow::ensure!(
                    (0.0..=1.0).contains(&glass_opacity),
                    "Use an opacity between 0 and 1"
                );
            }
            "sweep-colour" if stage == LayerStage::Morph && name.starts_with("text=") => {
                bitmap_sweep = linear_colour(value)?;
                bitmap_fit.get_or_insert(1);
            }
            "fit"
                if stage == LayerStage::Morph
                    && (name.starts_with("text=") || name.starts_with("image=")) =>
            {
                bitmap_fit = Some(match value {
                    "contain" => 1u32,
                    "cover" => 2,
                    _ => anyhow::bail!("Use fit=contain or fit=cover"),
                });
            }
            "align" if stage == LayerStage::Morph && name.starts_with("text=") => {
                bitmap_align = match value {
                    "left" => 0,
                    "center" => 1,
                    "right" => 2,
                    _ => anyhow::bail!("Use align=left, center or right"),
                };
                bitmap_fit.get_or_insert(1);
            }
            "radius" if stage == LayerStage::Morph && name.starts_with("image=") => {
                bitmap_radius = value.parse().context("Use a radius between 0 and 0.5")?;
                anyhow::ensure!(
                    (0.0..=0.5).contains(&bitmap_radius),
                    "Use a radius between 0 and 0.5"
                );
            }
            "channel0" | "channel1" | "channel2" | "channel3"
                if fragment_only && stage != LayerStage::Filter =>
            {
                let index = usize::from(key.as_bytes()[7] - b'0');
                let directory = shader_path
                    .parent()
                    .context("GLSL path needs a parent directory")?;
                anyhow::ensure!(assets[index].is_none(), "Duplicate GLSL channel {index}");
                assets[index] = Some(super::layer_bitmap::read(&directory.join(value))?);
                anyhow::ensure!(
                    assets
                        .iter()
                        .flatten()
                        .map(|asset| asset.as_raw().len())
                        .sum::<usize>()
                        <= MAX_LAYER_TEXTURE_BYTES,
                    "Shader textures exceed 96 MiB"
                );
            }
            _ => anyhow::bail!("Unknown layer option {key:?}"),
        }
    }
    let native_text =
        stage == LayerStage::Morph && name.starts_with("text=") && font != Some("bitmap");
    if native_text {
        bitmap_fit.get_or_insert(1);
    }
    let bitmap_body = || {
        if bitmap_fit.is_some() || bitmap_radius > 0.0 {
            let [r, g, b, a] = bitmap_sweep;
            format!(
                "const BITMAP_FIT: u32 = {}u;\nconst BITMAP_ALIGN: u32 = {bitmap_align}u;\nconst BITMAP_RADIUS: f32 = {:.8};\nconst BITMAP_SWEEP: vec4<f32> = vec4<f32>({r:.8},{g:.8},{b:.8},{a:.8});\n{}",
                bitmap_fit.unwrap_or(0),
                bitmap_radius,
                include_str!("../shaders/layers/bitmap-fit.wgsl")
            )
        } else {
            include_str!("../shaders/layers/bitmap.wgsl").into()
        }
    };
    let body = if stage != LayerStage::Filter
        && let Some(path) = name.strip_prefix("image=")
    {
        assets[0] = Some(super::layer_bitmap::read(Path::new(path))?);
        bitmap_body()
    } else if native_text && let Some(text) = name.strip_prefix("text=") {
        assets[0] = Some(super::layer_bitmap::label(
            text,
            font.unwrap_or("Sans 24"),
            colour,
        )?);
        rectangle.get_or_insert([0.03, 0.03, 0.35, 0.07]);
        bitmap_body()
    } else if stage == LayerStage::Filter
        && let Some(path) = name.strip_prefix("parallax=")
    {
        assets[0] = Some(super::layer_bitmap::depth(Path::new(path))?);
        include_str!("../shaders/layers/parallax.wgsl").into()
    } else {
        read_body(stage, name)?
    };
    let track_audio = uses_audio(&body);
    let track_cursor = uses_cursor(&body);
    let track_date = uses_date(&body);
    let track_power = uses_power(&body);
    let body = if cursor_effect {
        format!(
            "const CURSOR_STRENGTH: f32 = {intensity:.8};\nconst USE_DEPTH: bool = {};\n{body}",
            assets[0].is_some()
        )
    } else if weather {
        format!(
            "const WEATHER_WIND: f32 = {weather_wind:.7};\nconst WEATHER_GUST: f32 = {weather_gust:.7};\nconst WEATHER_LOAD: f32 = {weather_load:.7};\nconst SNOW_POOL: bool = {snow_pool};\n{body}"
        )
    } else if glass {
        let [r, g, b, a] = glass_tint;
        format!(
            "const GLASS_TINT: vec4<f32> = vec4<f32>({r:.8}, {g:.8}, {b:.8}, {:.8});\n{body}",
            a * glass_opacity
        )
    } else {
        body
    };
    let source = if fragment_only {
        super::layer_glsl::translate(stage, &body)?
    } else if supersample {
        assemble_supersampled(&body)
    } else {
        assemble(stage, &body)
    };
    validate_abi(stage, &source, fragment_only, assets[0].is_some())?;
    anyhow::ensure!(
        actions.iter().all(Option::is_none) || rectangle.is_some(),
        "A morph action needs a rectangle"
    );
    Ok(PreparedLayer {
        name: spec.to_owned(),
        source,
        fragment_only,
        assets,
        video: None,
        rectangle,
        particle_count: 0,
        additive,
        actions,
        track_pointer,
        track_audio,
        track_cursor,
        track_date,
        track_power,
    })
}

pub(crate) fn prepare_bitmap_layer(
    name: String,
    bitmap: image::RgbaImage,
    rectangle: Option<[f32; 4]>,
    body: &str,
) -> Result<PreparedLayer> {
    let source = assemble(LayerStage::Morph, body);
    validate_abi(LayerStage::Morph, &source, false, true)?;
    Ok(PreparedLayer {
        name,
        source,
        fragment_only: false,
        assets: [Some(bitmap), None, None, None],
        video: None,
        rectangle,
        particle_count: 0,
        additive: false,
        actions: Default::default(),
        track_pointer: false,
        track_audio: false,
        track_cursor: uses_cursor(body),
        track_date: uses_date(body),
        track_power: uses_power(body),
    })
}

pub(crate) fn prepare_scene_label(
    text: &str,
    font: &str,
    colour: &str,
    rect: [f32; 4],
) -> Result<PreparedLayer> {
    let bitmap = super::layer_bitmap::label(text, font, colour)?;
    let fit = include_str!("../shaders/layers/bitmap-fit.wgsl");
    let body = format!(
        "const BITMAP_FIT: u32 = 1u;\nconst BITMAP_ALIGN: u32 = 1u;\nconst BITMAP_RADIUS: f32 = 0.0;\nconst BITMAP_SWEEP: vec4<f32> = vec4<f32>(0.0);\n{fit}"
    );
    prepare_bitmap_layer("Workshop text".into(), bitmap, Some(rect), &body)
}

fn linear_colour(value: &str) -> Result<[f32; 4]> {
    let [r, g, b, a] =
        crate::media_source::parse_colour(value).context("Use #RRGGBB or #RRGGBBAA")?;
    let linear = |value| {
        let value = f32::from(value) / 255.0;
        if value <= 0.04045 {
            value / 12.92
        } else {
            ((value + 0.055) / 1.055).powf(2.4)
        }
    };
    Ok([linear(r), linear(g), linear(b), f32::from(a) / 255.0])
}

pub(crate) fn prepare_particle_layer(
    name: String,
    bitmap: image::RgbaImage,
    body: &str,
    count: u32,
) -> Result<PreparedLayer> {
    let source = format!("{UNIFORMS}\n{body}");
    validate_abi(LayerStage::Wallpaper, &source, false, true)?;
    Ok(PreparedLayer {
        name,
        source,
        fragment_only: false,
        assets: [Some(bitmap), None, None, None],
        video: None,
        rectangle: None,
        particle_count: count,
        additive: false,
        actions: Default::default(),
        track_pointer: false,
        track_audio: uses_audio(body),
        track_cursor: uses_cursor(body),
        track_date: false,
        track_power: uses_power(body),
    })
}

pub(super) fn uses_power(source: &str) -> bool {
    source.contains("frame.power") || source.contains("kldPower")
}

pub(super) fn uses_audio(source: &str) -> bool {
    ["audio_band(", "frame.audio", "kldAudio("]
        .iter()
        .any(|symbol| source.contains(symbol))
}

pub(super) fn uses_cursor(source: &str) -> bool {
    source.contains("frame.cursor") || source.contains("kldCursor")
}

pub(super) fn uses_date(source: &str) -> bool {
    source
        .split(|character: char| !(character.is_ascii_alphanumeric() || character == '_'))
        .any(|word| matches!(word, "date" | "iDate"))
}

fn parse_rectangle(value: &str) -> Result<[f32; 4]> {
    let coordinates: Vec<f32> = value.split(',').map(str::parse).collect::<Result<_, _>>()?;
    let result: [f32; 4] = coordinates
        .try_into()
        .map_err(|_| anyhow::anyhow!("Use rect=x,y,width,height"))?;
    validate_rectangle(result)?;
    Ok(result)
}

fn validate_rectangle(result: [f32; 4]) -> Result<()> {
    let [x, y, w, h] = result;
    anyhow::ensure!(
        result
            .iter()
            .all(|value| value.is_finite() && *value >= 0.0 && *value <= 1.0)
            && w > 0.0
            && h > 0.0
            && x + w <= 1.0
            && y + h <= 1.0,
        "Morph rectangle must fit inside the normalized output"
    );
    Ok(())
}

fn layer_limit(stage: LayerStage) -> usize {
    if stage == LayerStage::Morph {
        MAX_MORPHS_PER_OUTPUT
    } else {
        MAX_LAYERS_PER_STAGE
    }
}

fn short_identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn layout_cells(layout: &MorphLayout, count: usize) -> Result<Vec<[f32; 4]>> {
    validate_rectangle(layout.bounds)?;
    anyhow::ensure!(
        (0.0..=1.0).contains(&layout.gap),
        "Morph layout gap must be in 0..=1"
    );
    anyhow::ensure!(
        layout.columns <= MAX_MORPHS_PER_OUTPUT,
        "Too many layout columns"
    );
    let columns = if layout.columns == 0 {
        count
    } else {
        layout.columns.min(count)
    };
    let rows = count.div_ceil(columns);
    let [x, y, width, height] = layout.bounds;
    let cell_width = (width - layout.gap * (columns - 1) as f32) / columns as f32;
    let cell_height = (height - layout.gap * (rows - 1) as f32) / rows as f32;
    anyhow::ensure!(
        cell_width > 0.0 && cell_height > 0.0,
        "Morph layout gap leaves no room for its layers"
    );
    Ok((0..count)
        .map(|index| {
            [
                x + (index % columns) as f32 * (cell_width + layout.gap),
                y + (index / columns) as f32 * (cell_height + layout.gap),
                cell_width,
                cell_height,
            ]
        })
        .collect())
}

pub(super) fn assemble_supersampled(body: &str) -> String {
    let vertex = FRAME
        .split_once("@fragment")
        .expect("layer frame has a fragment entry")
        .0;
    [
        UNIFORMS,
        vertex,
        include_str!("../shaders/layers/supersample.wgsl"),
        body,
    ]
    .join("\n")
}

pub(super) fn assemble(stage: LayerStage, body: &str) -> String {
    match stage {
        LayerStage::Filter => [UNIFORMS, FRAME, SAMPLE, body].join("\n"),
        LayerStage::Morph | LayerStage::Wallpaper => [UNIFORMS, FRAME, body].join("\n"),
    }
}

fn validate_abi(stage: LayerStage, source: &str, fragment_only: bool, bitmap: bool) -> Result<()> {
    let module = naga::front::wgsl::parse_str(source)
        .map_err(|error| anyhow::anyhow!("{}", error.emit_to_string(source)))?;
    anyhow::ensure!(
        module.entry_points.len() == if fragment_only { 1 } else { 2 },
        "Layer defines an extra entry point"
    );
    let expected_bindings = if stage == LayerStage::Filter {
        4
    } else if fragment_only {
        6
    } else if bitmap {
        3
    } else {
        1
    };
    anyhow::ensure!(
        module
            .global_variables
            .iter()
            .filter(|(_, item)| item.binding.is_some())
            .count()
            == expected_bindings,
        "Layer defines an extra resource binding"
    );
    naga::valid::Validator::new(
        naga::valid::ValidationFlags::all(),
        naga::valid::Capabilities::empty(),
    )
    .validate(&module)
    .map_err(|error| anyhow::anyhow!("{}", error.emit_to_string(source)))?;
    Ok(())
}

fn read_body(stage: LayerStage, name: &str) -> Result<String> {
    if stage == LayerStage::Morph
        && let Some(text) = name.strip_prefix("text=")
    {
        return super::layer_text::body(text);
    }
    match (stage, name) {
        (LayerStage::Filter, "fxaa") => {
            return Ok(include_str!("../shaders/layers/fxaa.wgsl").into());
        }
        (LayerStage::Filter, "crt") => return Ok(include_str!("../shaders/layers/crt.wgsl").into()),
        (LayerStage::Filter, "mono") => {
            return Ok(include_str!("../shaders/layers/mono.wgsl").into());
        }
        (LayerStage::Filter, "parallax") => {
            return Ok(include_str!("../shaders/layers/parallax.wgsl").into());
        }
        (LayerStage::Filter, "pan" | "auto-pan") => {
            return Ok(include_str!("../shaders/layers/pan.wgsl").into());
        }
        (LayerStage::Morph, "spectrum") => {
            return Ok(include_str!("../shaders/layers/spectrum.wgsl").into());
        }
        (LayerStage::Morph, "pulse") => {
            return Ok(include_str!("../shaders/layers/pulse.wgsl").into());
        }
        (LayerStage::Morph, "audio-orbit") => {
            return Ok(include_str!("../shaders/layers/audio_orbit.wgsl").into());
        }
        (LayerStage::Morph, "drizzle" | "rain" | "downpour" | "storm")
        | (LayerStage::Filter, "rain-glass") => {
            let density = match name {
                "drizzle" => 0.42,
                "downpour" | "storm" => 1.0,
                _ => 0.74,
            };
            let rain = include_str!("../shaders/layers/rain.wgsl");
            let output = if stage == LayerStage::Filter {
                "let point = uv + rain.offset / frame.size;
                let spread = (1.0 + rain.focus * 6.0) / frame.size;
                let base = sample(point);
                let soft = (sample(point + spread).rgb + sample(point - spread).rgb
                    + sample(point + spread * vec2<f32>(-1.0, 1.0)).rgb
                    + sample(point + spread * vec2<f32>(1.0, -1.0)).rgb) * 0.25;
                let transmitted = mix(base.rgb, soft, rain.focus * 0.56);
                return vec4<f32>(mix(transmitted, rain.colour, rain.alpha), base.a);"
            } else {
                "return vec4<f32>(rain.colour, rain.alpha);"
            };
            return Ok(format!(
                "const RAIN_DENSITY: f32 = {density:.4};\nconst RAIN_STORM: bool = {};\n{rain}\nfn layer(uv: vec2<f32>) -> vec4<f32> {{ let rain = rain_at(uv); {output} }}",
                name == "storm",
            ));
        }
        (LayerStage::Morph, "snow" | "blizzard") => {
            let snow = include_str!("../shaders/layers/snow.wgsl");
            return Ok(format!(
                "const BLIZZARD: bool = {};\n{snow}",
                name == "blizzard"
            ));
        }
        (LayerStage::Morph, "fog" | "clouds") => {
            let fog = include_str!("../shaders/layers/fog.wgsl");
            return Ok(format!("const LOW_FOG: bool = {};\n{fog}", name == "fog"));
        }
        (LayerStage::Morph, "lightning") => {
            return Ok(include_str!("../shaders/layers/lightning.wgsl").into());
        }
        (LayerStage::Morph, "glass-meter" | "glass-battery" | "glass-clock") => {
            let sample = match name {
                "glass-battery" => {
                    "let colour = select(vec3<f32>(0.38, 0.93, 0.69), vec3<f32>(1.0, 0.31, 0.42), frame.power.x < 0.20); return vec4<f32>(frame.power.x, colour);"
                }
                "glass-clock" => "return vec4<f32>(fract(frame.date.w / 3600.0), 0.52, 0.74, 1.0);",
                _ => "return vec4<f32>(clamp(frame.data.x, 0.0, 1.0), 0.46, 0.85, 1.0);",
            };
            let glass = include_str!("../shaders/layers/glass-instrument.wgsl");
            return Ok(format!(
                "fn instrument_value(uv: vec2<f32>) -> vec4<f32> {{ {sample} }}\n{glass}"
            ));
        }
        (LayerStage::Morph, "battery") => {
            return Ok(include_str!("../shaders/layers/battery.wgsl").into());
        }
        (LayerStage::Morph, "heart") => return Ok(HEART.into()),
        (
            LayerStage::Morph,
            "glass-panel"
            | "glass-lyrics"
            | "glass-prev"
            | "glass-play"
            | "glass-pause"
            | "glass-next"
            | "glass-shade"
            | "glass-progress"
            | "glass-shuffle"
            | "glass-shuffle-active"
            | "glass-repeat"
            | "glass-repeat-active"
            | "glass-repeat-track",
        ) => {
            let role = match name {
                "glass-panel" => 0,
                "glass-lyrics" => 1,
                "glass-prev" => 2,
                "glass-play" => 3,
                "glass-pause" => 4,
                "glass-next" => 5,
                "glass-shade" => 6,
                "glass-progress" => 7,
                "glass-shuffle" | "glass-shuffle-active" => 8,
                _ => 9,
            };
            let glass = include_str!("../shaders/layers/glass.wgsl");
            let active = name.ends_with("-active") || name == "glass-repeat-track";
            return Ok(format!(
                "const GLASS_ROLE: u32 = {role}u;\nconst GLASS_ACTIVE: bool = {active};\nconst REPEAT_TRACK: bool = {};\n{glass}",
                name == "glass-repeat-track"
            ));
        }
        (LayerStage::Morph, "pointer") => {
            return Ok("fn layer(uv: vec2<f32>) -> vec4<f32> { return vec4<f32>(0.0); }".into());
        }
        _ => {}
    }
    let path = Path::new(name);
    if path.is_absolute() {
        anyhow::ensure!(
            is_fragment_file(path) || path.extension().is_some_and(|ext| ext == "wgsl"),
            "Expected a .wgsl, .glsl or .frag file"
        );
        return read_shader(path);
    }
    anyhow::ensure!(
        !name.is_empty()
            && name.len() <= 64
            && name
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-' || byte == b'_'),
        "Use a layer name or an absolute .wgsl file path"
    );
    let directory = match stage {
        LayerStage::Filter | LayerStage::Wallpaper => "shaders",
        LayerStage::Morph => "morphs",
    };
    let root = dirs::config_dir()
        .context("Missing configuration directory")?
        .join("kaleidux");
    let file = format!("{name}.wgsl");
    match read_shader(&root.join(directory).join(&file)) {
        Err(error)
            if stage == LayerStage::Filter
                && error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|io_error| io_error.kind() == std::io::ErrorKind::NotFound) =>
        {
            read_shader(&root.join("filters").join(file))
        }
        source => source,
    }
}

pub(crate) fn is_shader_file(path: &Path) -> bool {
    is_fragment_file(path)
        || path.extension().is_some_and(|ext| ext == "wgsl")
        || super::layer_shadertoy::is_manifest(path)
}

pub(crate) fn is_fragment_file(path: &Path) -> bool {
    matches!(
        path.extension().and_then(|ext| ext.to_str()),
        Some("glsl" | "frag" | "fs" | "fsh")
    )
}

fn preset_paths(path: &Path) -> Result<Vec<std::path::PathBuf>> {
    let source = read_shader(path)?;
    let root = path
        .parent()
        .context("GLSL preset has no parent directory")?;
    let mut fields = std::collections::HashMap::new();
    for line in source
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
    {
        anyhow::ensure!(
            !line.starts_with("#reference"),
            "Inherited GLSL presets need to be flattened"
        );
        if line.starts_with('#') {
            continue;
        }
        let (key, value) = line
            .split_once('=')
            .context("Expected GLSL preset key = value")?;
        anyhow::ensure!(
            fields
                .insert(key.trim(), value.trim().trim_matches('"'))
                .is_none(),
            "Duplicate GLSL preset key {key:?}"
        );
    }
    let count: usize = fields
        .remove("shaders")
        .context("GLSL preset needs a shader count")?
        .parse()?;
    anyhow::ensure!(
        (1..=MAX_LAYERS_PER_STAGE).contains(&count),
        "Invalid GLSL preset shader count"
    );
    let mut passes = Vec::with_capacity(count);
    for index in 0..count {
        let entry = fields
            .remove(format!("shader{index}").as_str())
            .context("GLSL preset is missing a pass")?;
        let pass = root.join(entry).canonicalize()?;
        anyhow::ensure!(
            is_fragment_file(&pass),
            "GLSL preset pass must be a fragment shader"
        );
        for (prefix, supported) in [
            ("scale_type", "source"),
            ("scale", "1.0"),
            ("filter_linear", "true"),
            ("wrap_mode", "clamp_to_edge"),
        ] {
            if let Some(value) = fields.remove(format!("{prefix}{index}").as_str()) {
                let supported_scale =
                    prefix == "scale" && value.parse::<f32>().is_ok_and(|scale| scale == 1.0);
                anyhow::ensure!(
                    value == supported || supported_scale,
                    "Unsupported GLSL preset setting {prefix}{index} = {value}"
                );
            }
        }
        passes.push(pass);
    }
    anyhow::ensure!(
        fields.is_empty(),
        "Unsupported GLSL preset settings {:?}",
        fields.keys()
    );
    Ok(passes)
}

fn read_shader(path: &Path) -> Result<String> {
    read_bounded(path, MAX_SHADER_BYTES).context("Read shader source")
}

pub(super) fn read_bounded(path: &Path, max_bytes: usize) -> Result<String> {
    // Non-regular inputs can keep a worker occupied indefinitely.
    // O_NONBLOCK also covers replacement with a FIFO between path lookup and open.
    use std::os::unix::fs::OpenOptionsExt;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    anyhow::ensure!(
        metadata.is_file() && metadata.len() <= max_bytes as u64,
        "Shader source must be a regular file no larger than {max_bytes} bytes"
    );
    let mut source = String::new();
    file.take((max_bytes + 1) as u64)
        .read_to_string(&mut source)?;
    anyhow::ensure!(
        source.len() <= max_bytes,
        "Shader exceeds {max_bytes} bytes"
    );
    Ok(source)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn built_in_layers_obey_the_fragment_abi() {
        for (stage, name) in [
            (LayerStage::Filter, "crt"),
            (LayerStage::Filter, "fxaa"),
            (
                LayerStage::Morph,
                "glass-panel|aa=4x|tint=#d8ebff|opacity=0.6",
            ),
            (LayerStage::Morph, "snow|pool=false"),
            (LayerStage::Morph, "glass-battery"),
            (LayerStage::Morph, "glass-clock"),
            (LayerStage::Morph, "glass-meter"),
            (LayerStage::Filter, "mono"),
            (LayerStage::Filter, "pan"),
            (LayerStage::Filter, "parallax|intensity=0.8"),
            (LayerStage::Filter, "rain-glass"),
            (LayerStage::Morph, "spectrum"),
            (LayerStage::Morph, "audio-orbit"),
            (LayerStage::Morph, "rain"),
            (LayerStage::Morph, "snow"),
            (LayerStage::Morph, "fog"),
            (LayerStage::Morph, "drizzle"),
            (LayerStage::Morph, "downpour"),
            (LayerStage::Morph, "storm|wind=-0.6|gust=0.8|load=1"),
            (LayerStage::Morph, "clouds"),
            (LayerStage::Morph, "blizzard"),
            (LayerStage::Morph, "lightning"),
            (LayerStage::Morph, "heart"),
            (LayerStage::Morph, "glass-panel"),
            (LayerStage::Morph, "glass-lyrics"),
            (LayerStage::Morph, "glass-prev"),
            (LayerStage::Morph, "glass-play"),
            (LayerStage::Morph, "glass-pause"),
            (LayerStage::Morph, "glass-next"),
            (LayerStage::Morph, "glass-shade"),
            (LayerStage::Morph, "pulse"),
            (LayerStage::Morph, "text=Kaleidux"),
        ] {
            prepare_layer(stage, name).unwrap();
        }
    }

    #[test]
    fn shadertoy_fragment_uses_the_layer_layout() {
        let source = super::super::layer_glsl::translate(
            LayerStage::Filter,
            "void mainImage(out vec4 colour, in vec2 xy) { colour = texture(iChannel0, xy / iResolution.xy); }",
        )
        .unwrap();
        validate_abi(LayerStage::Filter, &source, true, false).unwrap();
    }

    #[test]
    fn shader_cannot_add_bindings() {
        let body = "@group(0) @binding(1) var x: sampler;
                    fn layer(uv: vec2<f32>) -> vec4<f32> { return vec4<f32>(uv, 0.0, 1.0); }";
        assert!(
            validate_abi(
                LayerStage::Morph,
                &assemble(LayerStage::Morph, body),
                false,
                false
            )
            .is_err()
        );
    }
}
