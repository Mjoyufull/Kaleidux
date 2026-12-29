//! Keeps the heart in sync with the wallpaper actually selected on each output.

use crate::{main_loop::MainLoopContext, monitor_manager::MonitorManager, renderer::Renderer};
use std::{collections::HashMap, path::Path, time::Instant};

impl MainLoopContext {
    pub(crate) fn sync_love_buttons(&mut self, composed: bool, now: Instant) {
        let position = self.monitor_manager.love_heart_position();
        let revision = self.monitor_manager.rating_revision();
        let refresh = self.love_revision != revision;
        self.love_revision = revision;
        for (name, renderer) in &mut self.renderers {
            if !self.monitor_manager.has_display_profile(name) {
                self.monitor_manager
                    .register_display(crate::cache::taste::DisplayProfile {
                        name: name.clone(),
                        width: renderer.config.width,
                        height: renderer.config.height,
                        ppi: None,
                    });
            }
            let source = self
                .monitor_manager
                .outputs
                .get(name)
                .and_then(|output| output.current_path.as_deref());
            let Some((source, position)) = source.zip(position).filter(|(source, _)| {
                self.preview.is_none()
                    && !renderer.content_is_loading()
                    && !self.pending_video_switches.contains_key(name)
                    && (!crate::renderer::is_shader_file(source) && !crate::scene::is_scene(source)
                        || renderer.shader_wallpaper().map(Path::new) == Some(source))
            }) else {
                renderer.clear_love_mark();
                continue;
            };
            if renderer
                .love_mark()
                .is_some_and(|mark| mark.source == source)
            {
                renderer.set_love_mark_position(position);
                if refresh {
                    renderer.set_rating(
                        source,
                        self.monitor_manager.wallpaper_rating(source, name),
                        now,
                    );
                }
            } else {
                let rating = self.monitor_manager.wallpaper_rating(source, name);
                let animation = (rating > 1.0 && self.monitor_manager.animate_loved_wallpapers())
                    .then_some(now);
                renderer.set_love_mark(source, position, rating, animation, composed);
            }
        }
        super::love_menu::sync(self);
    }
}

pub(crate) fn toggle(
    ctx: &mut MainLoopContext,
    output: &str,
    secondary: bool,
    held: bool,
) -> anyhow::Result<()> {
    if ctx.preview.is_some() || ctx.powered_off_outputs.contains(output) {
        return Ok(());
    }
    if secondary && held {
        super::love_menu::open(ctx, output);
        return Ok(());
    }
    let Some(mark) = ctx.renderers.get(output).and_then(Renderer::love_mark) else {
        return Ok(());
    };
    let source = mark.source.clone();
    let multiplier = if secondary {
        if mark.rating == 0.0 {
            1.0
        } else if mark.rating < 1.0 {
            0.0
        } else {
            0.25
        }
    } else if mark.rating > 1.0 {
        1.0
    } else {
        2.0
    };
    ctx.monitor_manager
        .rate_wallpaper(&source, output, multiplier)?;
    if let Some(renderer) = ctx.renderers.get_mut(output) {
        renderer.set_rating(&source, multiplier, Instant::now());
    }
    if multiplier == 0.0 {
        let changes = ctx.monitor_manager.handle_next(Some(output.to_owned()));
        ctx.load_content_changes(
            changes,
            "DISLIKE",
            crate::content::switch::ContentLoadMode::Normal,
        );
    }
    Ok(())
}

pub(super) fn set(
    manager: &mut MonitorManager,
    renderers: &mut HashMap<String, Renderer>,
    source: String,
    multiplier: f32,
) -> anyhow::Result<()> {
    manager.love_file(source.clone(), multiplier)?;
    let now = Instant::now();
    for (name, renderer) in renderers {
        let rating = manager.wallpaper_rating(Path::new(&source), name);
        renderer.set_rating(Path::new(&source), rating, now);
    }
    Ok(())
}
