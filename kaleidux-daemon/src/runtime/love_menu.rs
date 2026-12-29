//! Monitor rating selector built from the existing morph group and input machinery.

use crate::main_loop::MainLoopContext;
use kaleidux_common::{
    LayerSelection, LayerStage, MorphPresentation, MorphSurface, MorphSurfaceLayer, Request,
};
use std::path::PathBuf;

pub(super) const GROUP: &str = "_kld-love-menu";

pub(crate) struct LoveMenu {
    source: PathBuf,
    targets: Vec<String>,
}

pub(super) fn open(ctx: &mut MainLoopContext, output: &str) {
    let Some(renderer) = ctx.renderers.get(output) else {
        return;
    };
    let Some(mark) = renderer.love_mark() else {
        return;
    };
    let mut targets: Vec<_> = ctx.monitor_manager.outputs.keys().cloned().collect();
    targets.sort_unstable();
    // Fit the menu to the output. Use discrete buttons so all operations remain
    // accessible on a mouse, including the hard-dislike and neutral states.
    let row = (0.065f32).min(0.75 / (targets.len() + 1) as f32);
    let width = (560.0 / renderer.config.width.max(1) as f32).clamp(0.32, 0.92);
    let height = row * (targets.len() + 1) as f32 + 0.02;
    let left = (mark.position[0] - width).clamp(0.02, 0.98 - width);
    let top = (mark.position[1] - height - 0.05).clamp(0.02, 0.98 - height);
    let mut layers = vec![format!(
        "glass-panel|rect={left},{top},{width},{height}|opacity=0.9"
    )];
    layers.push(format!(
        "text=Rate on display|align=left|rect={},{},{},{}",
        left + 0.015,
        top + 0.005,
        width * 0.72,
        row
    ));
    layers.push(format!(
        "text=Close|action=kld-love-close|rect={},{},{},{}",
        left + width * 0.78,
        top + 0.005,
        width * 0.20,
        row
    ));
    for (index, target) in targets.iter().enumerate() {
        let y = top + 0.01 + row * (index + 1) as f32;
        let label = target.replace(['|', '\n', '\r'], " ");
        layers.push(format!(
            "text={label}|align=left|rect={},{y},{},{row}",
            left + 0.012,
            width * 0.35
        ));
        for (column, (label, value, colour)) in [
            ("♥", "2", "#ff729d"),
            ("−", "0.25", "#20baff"),
            ("×", "0", "#1878ff"),
            ("○", "1", "#ffffff"),
        ]
        .into_iter()
        .enumerate()
        {
            let x = left + width * (0.38 + 0.15 * column as f32);
            layers.push(format!("text={label}|colour={colour}|action=kld-love-rate-{index}-{value}|rect={x},{y},{},{row}", width * 0.14));
        }
    }
    let separate =
        renderer.layer_shell && renderer.config.alpha_mode != wgpu::CompositeAlphaMode::Opaque;
    let selection = LayerSelection {
        output: Some(output.to_owned()),
        stage: LayerStage::Morph,
        layers,
        fps: 0,
        group: Some(GROUP.to_owned()),
        layout: None,
        presentation: MorphPresentation {
            order: i16::MAX,
            enter_ms: 180,
            surface: separate.then_some(MorphSurface {
                layer: MorphSurfaceLayer::Bottom,
                panel: None,
                keyboard: false,
            }),
        },
    };
    ctx.love_menus.insert(
        output.to_owned(),
        LoveMenu {
            source: mark.source.clone(),
            targets,
        },
    );
    let sender = ctx.rule_command_sender.clone();
    tokio::spawn(async move {
        match super::prepared_command::prepare_command(Request::LayersSet(selection)).await {
            Ok(command) => {
                let (reply, result) = tokio::sync::oneshot::channel();
                if sender.send((command, reply)).await.is_ok()
                    && let Ok(kaleidux_common::Response::Error(error)) = result.await
                {
                    tracing::warn!("Could not open rating menu: {error}");
                }
            }
            Err(error) => tracing::warn!("Could not prepare rating menu: {error:#}"),
        }
    });
}

pub(super) fn sync(ctx: &mut MainLoopContext) {
    ctx.love_menus.retain(|output, menu| {
        ctx.renderers
            .get(output)
            .and_then(crate::renderer::Renderer::love_mark)
            .is_some_and(|mark| mark.source == menu.source)
    });
    for (name, renderer) in &mut ctx.renderers {
        if !ctx.love_menus.contains_key(name) && renderer.has_morph_group(GROUP) {
            renderer.replace_layers(
                LayerStage::Morph,
                None,
                false,
                Some(GROUP),
                Default::default(),
            );
        }
    }
}

pub(super) fn activate(ctx: &mut MainLoopContext, output: &str, action: &str) -> bool {
    if action != "kld-love-close" && !action.starts_with("kld-love-rate-") {
        return false;
    }
    let Some(menu) = ctx.love_menus.remove(output) else {
        return true;
    };
    if let Some((index, rating)) = action
        .strip_prefix("kld-love-rate-")
        .and_then(|action| action.split_once('-'))
        && let (Ok(index), Ok(rating)) = (index.parse::<usize>(), rating.parse::<f32>())
        && let Some(target) = menu.targets.get(index)
    {
        if let Err(error) = ctx
            .monitor_manager
            .rate_wallpaper(&menu.source, target, rating)
        {
            tracing::warn!("Could not rate wallpaper: {error:#}");
        } else if let Some(renderer) = ctx.renderers.get_mut(target) {
            renderer.set_rating(&menu.source, rating, std::time::Instant::now());
        }
    }
    sync(ctx);
    true
}
