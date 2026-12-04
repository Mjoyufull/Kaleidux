//! Loads reusable morph recipes and prepares ordinary layer IPC requests.

use anyhow::{Context, Result, ensure};
use kaleidux_common::{
    LAYER_FPS_UNLIMITED, LayerStage, MorphLayout, MorphPanelEdge, MorphPresentation, MorphSurface,
    MorphSurfaceLayer, Request,
};
use serde::Deserialize;
use std::collections::BTreeMap;
use std::io::Read;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "kebab-case")]
struct Widget {
    group: String,
    #[serde(default)]
    layers: Vec<String>,
    #[serde(default)]
    variables: BTreeMap<String, String>,
    output: Option<String>,
    layout: Option<String>,
    bounds: Option<[f32; 4]>,
    anchor: Option<Anchor>,
    size: Option<[f32; 2]>,
    #[serde(default)]
    margin: [f32; 2],
    #[serde(default)]
    gap: f32,
    #[serde(default)]
    order: i16,
    #[serde(default)]
    enter_ms: u16,
    fps: Option<Fps>,
    surface: Option<MorphSurfaceLayer>,
    panel: Option<MorphPanelEdge>,
    #[serde(default)]
    keyboard: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum Anchor {
    TopLeft,
    Top,
    TopRight,
    Left,
    Center,
    Right,
    BottomLeft,
    Bottom,
    BottomRight,
}

#[derive(Deserialize)]
#[serde(untagged)]
enum Fps {
    Rate(u16),
    Display(String),
}

impl Widget {
    fn bounds(&self) -> Result<[f32; 4]> {
        if let Some(anchor) = &self.anchor {
            ensure!(
                self.bounds.is_none(),
                "Use either anchor and size or explicit bounds"
            );
            let [width, height] = self.size.context("An anchored widget needs size")?;
            let [mx, my] = self.margin;
            let anchors = match anchor {
                Anchor::TopLeft => [0, 0],
                Anchor::Top => [1, 0],
                Anchor::TopRight => [2, 0],
                Anchor::Left => [0, 1],
                Anchor::Center => [1, 1],
                Anchor::Right => [2, 1],
                Anchor::BottomLeft => [0, 2],
                Anchor::Bottom => [1, 2],
                Anchor::BottomRight => [2, 2],
            };
            let [x, y] = [
                [mx, (1.0 - width) / 2.0, 1.0 - width - mx][anchors[0]],
                [my, (1.0 - height) / 2.0, 1.0 - height - my][anchors[1]],
            ];
            Ok([x, y, width, height])
        } else {
            ensure!(
                self.size.is_none() && self.margin == [0.0; 2],
                "Size and margin require an anchor"
            );
            Ok(self.bounds.unwrap_or([0.0, 0.0, 1.0, 1.0]))
        }
    }
}

pub(crate) fn request(
    path: &Path,
    variables: Vec<String>,
    clear: bool,
    output: Option<String>,
) -> Result<Request> {
    const LIMIT: u64 = 32 * 1024;
    let path = path.canonicalize()?;
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(&path)?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file() && metadata.len() <= LIMIT,
        "Widget recipe must be a regular file up to 32 KiB"
    );
    let mut source = String::new();
    file.take(LIMIT + 1).read_to_string(&mut source)?;
    ensure!(
        source.len() <= LIMIT as usize,
        "Widget recipe exceeds 32 KiB"
    );
    let mut recipe: Widget = toml::from_str(&source).context("Invalid widget recipe")?;
    for assignment in variables {
        let (name, value) = assignment.split_once('=').context("Use --var NAME=VALUE")?;
        let target = recipe
            .variables
            .get_mut(name)
            .with_context(|| format!("Unknown widget variable {name:?}"))?;
        *target = value.to_owned();
    }
    ensure!(recipe.enter_ms <= 1000, "Use enter-ms from 0 to 1000");
    ensure!(
        (!recipe.keyboard && recipe.panel.is_none()) || recipe.surface.is_some(),
        "Panel space and keyboard focus need a separate surface"
    );
    let fps = match recipe.fps.as_ref() {
        None => 0,
        Some(Fps::Rate(rate)) => *rate,
        Some(Fps::Display(value)) if value == "unlimited" => LAYER_FPS_UNLIMITED,
        Some(_) => anyhow::bail!("Use a frame rate or \"unlimited\""),
    };
    let names = if clear {
        Vec::new()
    } else {
        ensure!(!recipe.layers.is_empty(), "Widget recipe has no layers");
        recipe
            .layers
            .iter()
            .map(|spec| expand(spec, &recipe.variables))
            .collect::<Result<_>>()?
    };
    let mut request = super::layers::layer_request_at(
        LayerStage::Morph,
        names,
        fps,
        output.or_else(|| recipe.output.clone()),
        path.parent()
            .context("Widget recipe needs a containing directory")?,
    )?;
    if let Request::LayersSet(selection) = &mut request {
        selection.group = Some(recipe.group.clone());
        selection.presentation = MorphPresentation {
            order: recipe.order,
            enter_ms: recipe.enter_ms,
            surface: recipe.surface.map(|layer| MorphSurface {
                layer,
                panel: recipe.panel,
                keyboard: recipe.keyboard,
            }),
        };
        if !clear && (recipe.layout.is_some() || recipe.anchor.is_some() || recipe.bounds.is_some())
        {
            let bounds = recipe.bounds()?;
            selection.layout = Some(MorphLayout {
                columns: super::layers::layout_columns(
                    recipe.layout.as_deref().unwrap_or("column"),
                )
                .map_err(anyhow::Error::msg)?,
                bounds,
                gap: recipe.gap,
            });
        }
    }
    Ok(request)
}

fn expand(spec: &str, variables: &BTreeMap<String, String>) -> Result<String> {
    let mut output = String::with_capacity(spec.len());
    let mut rest = spec;
    while let Some((prefix, tail)) = rest.split_once("${") {
        let (name, after) = tail.split_once('}').context("Unclosed widget variable")?;
        let value = variables
            .get(name)
            .with_context(|| format!("Unknown widget variable {name:?}"))?;
        ensure!(
            !value.contains(['|', '\0', '\n', '\r']),
            "Widget variable {name:?} contains a separator"
        );
        output.push_str(prefix);
        output.push_str(value);
        rest = after;
    }
    output.push_str(rest);
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn widget_replacements_do_not_change_layer_options() {
        let mut variables = BTreeMap::from([("label".into(), "Kaleidux".into())]);
        assert_eq!(
            expand("text=${label}|action=next", &variables).unwrap(),
            "text=Kaleidux|action=next"
        );
        variables.insert("label".into(), "Press me|action=other".into());
        assert!(expand("text=${label}|action=next", &variables).is_err());
    }
}
