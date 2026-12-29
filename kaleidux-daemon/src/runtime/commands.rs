//! Applies IPC requests to the display-loop-owned monitor and playback state.

use super::prepared_command::PreparedCommand;
use crate::content::sessions::{set_pending_video_session, stop_video_player_in_background};
use crate::content::switch::{
    ContentSwitchContext, ContentSwitchRequest, switch_wallpaper_content,
};
use crate::image::runtime_cache::ordered_pending_content_switches;
use crate::main_loop::CommandContext;
use crate::orchestration;
use kaleidux_common::{Request, Response};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::Ordering;
use tracing::{error, info};

/// Handle an IPC command request.
pub(crate) async fn handle_command(
    command: PreparedCommand,
    mut ctx: CommandContext<'_>,
) -> Response {
    let transition_override = command.transition_override;
    let mut req = match command.request {
        Request::LayersSet(selection) => {
            let Some(layers) = command.compiled_layers else {
                return Response::Error("Layers were not compiled".into());
            };
            return layers
                .install(
                    &mut ctx,
                    command.layer_rule_ticket,
                    selection.group.as_deref(),
                    selection.presentation,
                )
                .map(|()| Response::Ok)
                .unwrap_or_else(|error| Response::Error(format!("{error:#}")));
        }
        Request::LayerInputs(inputs) => {
            return super::layer_commands::input(&mut ctx, inputs)
                .unwrap_or_else(|error| Response::Error(format!("{error:#}")));
        }
        Request::LayersQuery { output } => {
            return super::layer_commands::query(&ctx, output)
                .unwrap_or_else(|error| Response::Error(format!("{error:#}")));
        }
        Request::Web(request) => {
            return super::layer_commands::web(&mut ctx, request)
                .unwrap_or_else(|error| Response::Error(format!("{error:#}")));
        }
        Request::MorphWatch { .. } => {
            return Response::Error("Use the morph event socket stream".into());
        }
        Request::SetReveal { path, output, .. } | Request::SetTransition { path, output, .. } => {
            if transition_override.is_none() {
                return Response::Error("Transition was not prepared".into());
            }
            Request::Set { path, output }
        }
        request => request,
    };
    if let Request::PreviewEnd { apply } = req {
        let Some(state) = ctx.preview.take() else {
            return Response::Error("No preview is active".into());
        };
        if apply && state.is_loading(&ctx) {
            *ctx.preview = Some(state);
            return Response::Error("Preview is still loading".into());
        }
        state.finish(apply, &mut ctx);
        return Response::Ok;
    }
    if ctx.preview.is_some()
        && matches!(
            &req,
            Request::Preview { .. }
                | Request::Jump { .. }
                | Request::Set { .. }
                | Request::SetSequence { .. }
                | Request::Img { .. }
                | Request::Switch { .. }
                | Request::Next { .. }
                | Request::Prev { .. }
                | Request::Clear { .. }
                | Request::Reload
                | Request::Stop
                | Request::Playlist(_)
                | Request::Blacklist(_)
                | Request::Love { .. }
                | Request::Rate { .. }
                | Request::LoveCurrent { .. }
                | Request::Unlove { .. }
        )
    {
        return Response::Error(
            "End the current preview first (preview-end or preview-end --apply)".into(),
        );
    }
    if matches!(&req, Request::Kill)
        && let Some(state) = ctx.preview.take()
    {
        state.finish(true, &mut ctx);
    }
    if let Request::Rate {
        path,
        output,
        multiplier,
    } = req
    {
        let skip_current = path.is_none() && multiplier == 0.0;
        if let Err(error) = super::layer_commands::rate(&mut ctx, path, output.clone(), multiplier)
        {
            return Response::Error(error.to_string());
        }
        if skip_current {
            req = Request::Next { output };
        } else {
            return Response::Ok;
        }
    }
    if let Request::Love { path, multiplier } = req {
        return super::layer_commands::love(&mut ctx, path, multiplier);
    }
    if let Request::LoveCurrent { output, multiplier } = req {
        return super::layer_commands::love_current(&mut ctx, output, multiplier)
            .unwrap_or_else(|error| Response::Error(error.to_string()));
    }
    if let Request::Unlove { path } = req {
        return super::layer_commands::love(&mut ctx, path, 1.0);
    }
    let CommandContext {
        preview,
        monitor_manager,
        renderers,
        video_players,
        pending_video_switches,
        pending_image_video_stops,
        pending_video_sessions,
        metrics,
        frame_mailbox,
        image_tx,
        player_tx,
        player_event_tx,
        next_session_id,
        loop_start,
        shutdown_flag,
        display_power_suspended,
        powered_off_outputs,
        mpv_native_targets,
        mpv_composed_targets,
    } = ctx;
    let target = match &req {
        Request::Preview { output, .. }
        | Request::Jump { output, .. }
        | Request::Set { output, .. }
        | Request::SetSequence { output, .. }
        | Request::Img { output, .. }
        | Request::Next { output }
        | Request::Prev { output }
        | Request::Clear { output }
        | Request::History { output } => Some(output.clone()),
        _ => None,
    };
    let selected_output = if let Some(target) = target {
        match monitor_manager.command_output(
            target,
            renderers
                .iter()
                .map(|(name, renderer)| (name, renderer.config.width, renderer.config.height)),
        ) {
            Ok(output) => output,
            Err(error) => return Response::Error(error.to_string()),
        }
    } else {
        None
    };
    let req = match req {
        Request::Preview { path, .. } => Request::Preview {
            path,
            output: selected_output,
        },
        Request::Jump { path, .. } => Request::Jump {
            path,
            output: selected_output,
        },
        Request::SetSequence { path, seconds, .. } => Request::SetSequence {
            path,
            output: selected_output,
            seconds,
        },
        Request::Set { path, .. } => Request::Set {
            path,
            output: selected_output,
        },
        Request::Img { path, .. } => Request::Img {
            path,
            output: selected_output,
        },
        Request::Next { .. } => Request::Next {
            output: selected_output,
        },
        Request::Prev { .. } => Request::Prev {
            output: selected_output,
        },
        Request::Clear { .. } => Request::Clear {
            output: selected_output,
        },
        Request::History { .. } => Request::History {
            output: selected_output,
        },
        request => request,
    };
    let mut starting_preview = None;
    let req = match req {
        Request::Preview { path, output } => {
            if video_players.iter().any(|(name, player)| {
                player.renders_natively()
                    && output.as_ref().is_none_or(|target| {
                        target == name || monitor_manager.shares_playback_with(target, name)
                    })
            }) {
                return Response::Error("Preview requires composed libmpv playback".into());
            }
            if !pending_video_switches.is_empty()
                || renderers
                    .values()
                    .any(|renderer| renderer.transition_active || renderer.content_is_loading())
            {
                return Response::Error("Wait for the current wallpaper to finish loading".into());
            }
            let snapshot = monitor_manager.snapshot_queues();
            if let Err(error) = monitor_manager.prepare_media_selection(&path, &output, Some(false))
            {
                monitor_manager.end_preview(snapshot, false);
                return Response::Error(error.to_string());
            }
            starting_preview = Some(snapshot);
            Request::Next { output }
        }

        Request::Jump { path, output } => {
            if let Err(error) = monitor_manager.prepare_media_selection(&path, &output, Some(true))
            {
                return Response::Error(error.to_string());
            }
            monitor_manager.record_manual_selection(&path, &output);
            Request::Next { output }
        }
        Request::SetSequence {
            path,
            output,
            seconds,
        } => {
            if let Err(error) = monitor_manager.sequence_selection(&path, &output, seconds) {
                return Response::Error(error.to_string());
            }
            monitor_manager.record_manual_selection(&path, &output);
            Request::Next { output }
        }
        Request::Set { path, output } => {
            if let Err(error) = monitor_manager.prepare_media_selection(&path, &output, Some(false))
            {
                return Response::Error(error.to_string());
            }
            monitor_manager.record_manual_selection(&path, &output);
            Request::Next { output }
        }
        Request::Img { path, output } => {
            if let Err(error) = monitor_manager.prepare_media_selection(&path, &output, None) {
                return Response::Error(error.to_string());
            }
            monitor_manager.record_manual_selection(&path, &output);
            Request::Next { output }
        }
        request => request,
    };
    match req {
        Request::WallpaperInfo { .. } | Request::Frame(_) => {
            unreachable!("wallpaper data handled before dispatch")
        }
        Request::Preview { .. }
        | Request::PreviewEnd { .. }
        | Request::Jump { .. }
        | Request::Set { .. }
        | Request::SetSequence { .. }
        | Request::Workshop { .. }
        | Request::SetReveal { .. }
        | Request::SetTransition { .. }
        | Request::Img { .. } => {
            unreachable!("normalized image selection")
        }
        Request::Pregame {
            palette_seconds,
            depth_tool,
        } => monitor_manager
            .pregame(
                palette_seconds,
                depth_tool.map(Into::into),
                shutdown_flag.clone(),
            )
            .map(|()| Response::Ok)
            .unwrap_or_else(|error| Response::Error(error.to_string())),
        Request::PerfSnapshot => Response::PerfSnapshot(metrics.perf_snapshot()),
        Request::QueryOutputs => {
            let outputs = renderers
                .iter()
                .map(|(n, r)| kaleidux_common::OutputInfo {
                    name: n.clone(),
                    width: r.config.width,
                    height: r.config.height,
                    current_wallpaper: monitor_manager
                        .outputs
                        .get(n)
                        .and_then(|o| o.current_path.as_ref().map(|p| p.display().to_string())),
                })
                .collect();
            Response::OutputInfo(outputs)
        }
        request @ (Request::Next { .. } | Request::Switch { .. }) => {
            let changes = match request {
                Request::Next { output } => monitor_manager.handle_next(output),
                Request::Switch { outputs } => match monitor_manager.rotate_wallpapers(outputs) {
                    Ok(changes) => changes,
                    Err(error) => return Response::Error(error.to_string()),
                },
                _ => unreachable!(),
            };
            if let Some(snapshot) = starting_preview {
                *preview = Some(super::preview::PreviewState::begin(
                    snapshot,
                    changes.keys().cloned(),
                    renderers,
                    video_players,
                ));
                monitor_manager.begin_preview();
            }
            let batch = rand::random::<u64>();
            let ordered_changes = ordered_pending_content_switches(renderers, changes);
            for change in ordered_changes {
                switch_wallpaper_content(
                    ContentSwitchRequest {
                        name: change.name,
                        path: change.path,
                        content_type: change.content_type,
                        batch_id: Some(batch),
                        batch_trigger_time: Some(loop_start),
                        shared_image_target: change.shared_image_target,
                        transition_override: transition_override.clone(),
                        workshop_properties: command.workshop_properties.clone(),
                        network_recovery: false,
                        log_prefix: "NEXT",
                    },
                    ContentSwitchContext {
                        metrics,
                        next_session_id,
                        frame_mailbox,
                        monitor_manager,
                        renderers,
                        video_players,
                        pending_video_switches,
                        pending_image_video_stops,
                        pending_video_sessions,
                        image_tx,
                        player_tx,
                        player_event_tx,
                        shutdown_flag,
                        mpv_native_targets,
                        mpv_composed_targets,
                    },
                );
            }
            Response::Ok
        }
        Request::Prev { output } => {
            let changes = monitor_manager.handle_prev(output);
            let batch = rand::random::<u64>();
            let ordered_changes = ordered_pending_content_switches(renderers, changes);
            for change in ordered_changes {
                switch_wallpaper_content(
                    ContentSwitchRequest {
                        name: change.name,
                        path: change.path,
                        content_type: change.content_type,
                        batch_id: Some(batch),
                        batch_trigger_time: Some(loop_start),
                        shared_image_target: change.shared_image_target,
                        transition_override: None,
                        workshop_properties: None,
                        network_recovery: false,
                        log_prefix: "PREV",
                    },
                    ContentSwitchContext {
                        metrics,
                        next_session_id,
                        frame_mailbox,
                        monitor_manager,
                        renderers,
                        video_players,
                        pending_video_switches,
                        pending_image_video_stops,
                        pending_video_sessions,
                        image_tx,
                        player_tx,
                        player_event_tx,
                        shutdown_flag,
                        mpv_native_targets,
                        mpv_composed_targets,
                    },
                );
            }
            Response::Ok
        }
        Request::Kill => {
            shutdown_flag.store(true, Ordering::SeqCst);
            Response::Ok
        }
        Request::Playlist(cmd) => monitor_manager.handle_playlist_command(cmd),
        Request::Blacklist(cmd) => monitor_manager.handle_blacklist_command(cmd),
        Request::LoveitList => Response::LoveitList(monitor_manager.get_loveitlist()),
        Request::LayersSet(_)
        | Request::LayerInputs(_)
        | Request::LayersQuery { .. }
        | Request::MorphWatch { .. }
        | Request::MediaPlayerWatch { .. }
        | Request::WindowWatch
        | Request::MediaPlayer(_)
        | Request::Rate { .. }
        | Request::LoveCurrent { .. }
        | Request::Unlove { .. }
        | Request::Love { .. } => {
            unreachable!("layer commands handled before dispatch")
        }
        Request::History { output } => Response::History(monitor_manager.get_history(output)),
        Request::Reload => {
            info!("Reloading configuration...");
            match orchestration::Config::load().await {
                Ok(new_config) => {
                    super::commands_reload::apply(
                        new_config,
                        CommandContext {
                            preview,
                            monitor_manager,
                            renderers,
                            video_players,
                            pending_video_switches,
                            pending_image_video_stops,
                            pending_video_sessions,
                            metrics,
                            frame_mailbox,
                            image_tx,
                            player_tx,
                            player_event_tx,
                            next_session_id,
                            loop_start,
                            shutdown_flag,
                            display_power_suspended,
                            powered_off_outputs,
                            mpv_native_targets,
                            mpv_composed_targets,
                        },
                    );
                    info!("Configuration reloaded successfully");
                    Response::Ok
                }
                Err(e) => {
                    error!("Failed to reload config: {}", e);
                    Response::Error(format!("Failed to reload config: {}", e))
                }
            }
        }
        Request::Pause => {
            info!("[CMD] Manual pause requested");
            let transitioned = monitor_manager.set_paused(true);
            if transitioned {
                pause_active_video_players(video_players, pending_image_video_stops);
            }
            Response::Ok
        }
        Request::Resume => {
            info!("[CMD] Manual resume requested");
            let transitioned = monitor_manager.set_paused(false);
            if transitioned {
                resume_active_video_players(
                    video_players,
                    pending_image_video_stops,
                    display_power_suspended,
                    powered_off_outputs,
                    renderers,
                );
            } else if monitor_manager.is_paused() {
                info!(
                    "[CMD] Manual pause cleared, but cycling remains inhibited by: {:?}",
                    monitor_manager.inhibitors()
                );
            }
            Response::Ok
        }
        Request::Inhibit { reason } => match monitor_manager.inhibit(reason) {
            Ok(transitioned) => {
                if transitioned {
                    info!("[CMD] Inhibit requested; pausing video players");
                    pause_active_video_players(video_players, pending_image_video_stops);
                }
                Response::Ok
            }
            Err(e) => Response::Error(e.to_string()),
        },
        Request::Uninhibit { reason } => match monitor_manager.uninhibit(&reason) {
            Ok(transitioned) => {
                if transitioned {
                    info!("[CMD] All pause reasons cleared; resuming video players");
                    resume_active_video_players(
                        video_players,
                        pending_image_video_stops,
                        display_power_suspended,
                        powered_off_outputs,
                        renderers,
                    );
                } else if monitor_manager.is_paused() {
                    info!(
                        "[CMD] Inhibitor removed, but cycling remains paused (manual_pause={}, inhibitors={:?})",
                        monitor_manager.is_manual_paused(),
                        monitor_manager.inhibitors()
                    );
                }
                Response::Ok
            }
            Err(e) => Response::Error(e.to_string()),
        },
        Request::Web(_) => unreachable!("HTML requests are handled before playback commands"),
        Request::Power => Response::Power(super::battery::BatteryMonitor::default().status()),
        Request::Inhibitors => Response::Inhibitors(monitor_manager.inhibitors()),
        Request::Stop => {
            info!("[CMD] Stopping all video players");
            let names: HashSet<String> = video_players
                .keys()
                .chain(pending_video_switches.keys())
                .chain(pending_image_video_stops.keys())
                .cloned()
                .collect();
            for name in names {
                set_pending_video_session(pending_video_sessions, &name, None);
                pending_video_switches.remove(&name);
                frame_mailbox.clear_source(&name);
                if let Some(player) = video_players.remove(&name) {
                    stop_video_player_in_background(name.clone(), player);
                }
                if let Some(player) = pending_image_video_stops.remove(&name) {
                    stop_video_player_in_background(name, player);
                }
            }
            Response::Ok
        }
        Request::Clear { output } => {
            info!("[CMD] Clearing output: {:?}", output);
            let targets: Vec<String> = match output {
                Some(ref name) => {
                    if renderers.contains_key(name) {
                        vec![name.clone()]
                    } else {
                        return Response::Error(format!("Output not found: {}", name));
                    }
                }
                None => renderers.keys().cloned().collect(),
            };
            for name in targets {
                set_pending_video_session(pending_video_sessions, &name, None);
                pending_video_switches.remove(&name);
                frame_mailbox.clear_source(&name);
                let still_rotates = monitor_manager.has_slideshow_queue(&name);
                if let Some(output) = monitor_manager.outputs.get_mut(&name) {
                    output.current_path = None;
                    output.display_start_time = still_rotates.then(std::time::Instant::now);
                    output.next_change = None;
                }
                if let Some(vp) = video_players.remove(&name) {
                    stop_video_player_in_background(name.clone(), vp);
                }
                if let Some(vp) = pending_image_video_stops.remove(&name) {
                    stop_video_player_in_background(name.clone(), vp);
                }
                if let Some(r) = renderers.get_mut(&name) {
                    r.prepare_layer_rule(None);
                    r.clear_shader_wallpaper();
                    r.clear();
                }
            }
            Response::Ok
        }
    }
}

pub(super) fn clear_media(ctx: &mut CommandContext<'_>, name: &str) {
    set_pending_video_session(ctx.pending_video_sessions, name, None);
    ctx.pending_video_switches.remove(name);
    ctx.frame_mailbox.clear_source(name);
    for players in [&mut ctx.video_players, &mut ctx.pending_image_video_stops] {
        if let Some(player) = players.remove(name) {
            stop_video_player_in_background(name.to_owned(), player);
        }
    }
    if let Some(renderer) = ctx.renderers.get_mut(name) {
        renderer.clear_shader_wallpaper();
        renderer.clear();
    }
}

pub(super) fn pause_active_video_players(
    video_players: &HashMap<String, crate::video::VideoPlayer>,
    pending_image_video_stops: &HashMap<String, crate::video::VideoPlayer>,
) {
    for (name, player) in video_players.iter().chain(pending_image_video_stops.iter()) {
        if let Err(e) = player.pause() {
            error!("[CMD] Failed to pause video for {}: {}", name, e);
        }
    }
}

pub(super) fn resume_active_video_players(
    video_players: &HashMap<String, crate::video::VideoPlayer>,
    pending_image_video_stops: &HashMap<String, crate::video::VideoPlayer>,
    display_power_suspended: bool,
    powered_off_outputs: &std::collections::HashSet<String>,
    renderers: &HashMap<String, crate::renderer::Renderer>,
) {
    if display_power_suspended {
        info!("[CMD] Video resume deferred until compositor outputs are powered on");
    } else {
        for (name, player) in video_players.iter().chain(pending_image_video_stops.iter()) {
            if powered_off_outputs.contains(name)
                || renderers
                    .get(name)
                    .is_some_and(crate::renderer::Renderer::transition_playback_is_held)
            {
                continue;
            }
            if let Err(e) = player.resume() {
                error!("[CMD] Failed to resume video for {}: {}", name, e);
            } else {
                // Demand-driven native playback needs one seed credit after pause.
                player.request_video_frame();
            }
        }
    }
}
