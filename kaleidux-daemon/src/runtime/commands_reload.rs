//! Applies output configuration and recreates video sessions whose cadence or appsink audio topology changed.

use crate::content::sessions::stop_video_player_in_background;
use crate::content::switch::{
    ContentSwitchContext, ContentSwitchRequest, switch_wallpaper_content,
};
use crate::main_loop::CommandContext;
use crate::orchestration::Config;
use crate::queue::ContentType;
use std::collections::HashMap;

pub(super) fn apply(config: Config, ctx: CommandContext<'_>) {
    let old_settings: HashMap<_, _> = ctx
        .monitor_manager
        .outputs
        .iter()
        .map(|(name, output)| (name.clone(), output.config.clone()))
        .collect();
    ctx.monitor_manager.update_config(config);
    let mut restarts = Vec::new();
    for (name, renderer) in ctx.renderers.iter_mut() {
        renderer.invalidate_layer_rule();
        if let Some(output_config) = ctx.monitor_manager.get_output_config(name) {
            let kind = if renderer.valid_content_type == ContentType::Video
                || ctx.pending_video_switches.contains_key(name)
            {
                ContentType::Video
            } else {
                ContentType::Image
            };
            let path = ctx
                .monitor_manager
                .outputs
                .get(name)
                .and_then(|output| output.current_path.as_ref());
            let restart = old_settings.get(name).is_some_and(|old| {
                if kind == ContentType::Image {
                    return old.tile != output_config.tile;
                }
                old.video_fps != output_config.video_fps
                    || (output_config.smooth_loop.is_some()
                        && old.smooth_loop.is_none()
                        && ctx
                            .video_players
                            .get(name)
                            .is_some_and(crate::video::VideoPlayer::renders_natively))
                    || ((old.gif_speed != output_config.gif_speed
                        || old.gif_loop != output_config.gif_loop)
                        && path.is_some_and(|path| crate::video::is_gif_path(path)))
                    || old.duration != output_config.duration
                    || old.long_video_excerpts != output_config.long_video_excerpts
                    || old.margin != output_config.margin
                    || ((old.volume == 0) != (output_config.volume == 0)
                        && (ctx.pending_video_switches.contains_key(name)
                            || ctx
                                .video_players
                                .get(name)
                                .is_some_and(|player| player.is_appsink_backend())))
            });
            if restart && let Some(path) = path {
                restarts.push((name.clone(), path.clone(), kind));
            }
            if let Some(player) = ctx.video_players.get_mut(name) {
                if player.uses_canvas_inputs()
                    && old_settings
                        .get(name)
                        .is_some_and(|old| old.web_volume != output_config.web_volume)
                {
                    player.apply_web_state(&Default::default(), Some(output_config.web_volume));
                }
                player.set_volume(output_config.volume as f64 / 100.0);
            }
            renderer.apply_config(output_config);
        }
    }
    let batch = rand::random::<u64>();
    // Retire the whole batch before any replacement looks for active peers.
    // Otherwise early replacements inherit the old cohort while the last one
    // receives the new batch, splitting decode and audio ownership.
    for (name, _, _) in &restarts {
        if let Some(player) = ctx.video_players.remove(name) {
            stop_video_player_in_background(name.clone(), player);
        }
    }
    for (name, path, kind) in restarts {
        switch_wallpaper_content(
            ContentSwitchRequest {
                name,
                path,
                content_type: kind,
                batch_id: Some(batch),
                batch_trigger_time: Some(ctx.loop_start),
                shared_image_target: None,
                transition_override: None,
                workshop_properties: None,
                network_recovery: false,
                log_prefix: "RELOAD",
            },
            ContentSwitchContext {
                metrics: ctx.metrics,
                next_session_id: ctx.next_session_id,
                frame_mailbox: ctx.frame_mailbox,
                monitor_manager: ctx.monitor_manager,
                renderers: ctx.renderers,
                video_players: ctx.video_players,
                pending_video_switches: ctx.pending_video_switches,
                pending_image_video_stops: ctx.pending_image_video_stops,
                pending_video_sessions: ctx.pending_video_sessions,
                image_tx: ctx.image_tx,
                player_tx: ctx.player_tx,
                player_event_tx: ctx.player_event_tx,
                shutdown_flag: ctx.shutdown_flag,
                mpv_native_targets: ctx.mpv_native_targets,
                mpv_composed_targets: ctx.mpv_composed_targets,
            },
        );
    }
}
