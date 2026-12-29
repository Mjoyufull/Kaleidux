use crate::background::{self, BackgroundWorkKind};
use crate::content::sessions::{
    PendingVideoSessions, PendingVideoSwitch, set_pending_video_session,
    stop_video_player_in_background,
};
use crate::content::video_start::{
    VideoPlayerStartContext, VideoPlayerStartRequest, create_and_start_video_player,
};
use crate::image::prefetch;
use crate::image::runtime_cache::{
    begin_image_prefetch_generation, request_prepared_image_payload, schedule_image_prefetch_plan,
};
use crate::main_loop::LoadedImage;
use crate::metrics;
use crate::monitor_manager;
use crate::orchestration::VideoFpsProfile;
use crate::queue;
use crate::renderer;
use crate::runtime::prepared_command::TransitionOverride;
use crate::video;
use kaleidux_common::Transition;
use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;
use tracing::{debug, error, info, warn};

const DEFAULT_LOW_POWER_MAX_PUBLISH_FPS: u32 = 12;
const DEFAULT_MEDIUM_MAX_PUBLISH_FPS: u32 = 24;
const DEFAULT_HIGH_MAX_PUBLISH_FPS: u32 = 48;
const MAX_CONFIGURED_MAX_PUBLISH_FPS: u32 = 120;

static STOP_VIDEO_ON_IMAGE_SWITCH: once_cell::sync::Lazy<bool> = once_cell::sync::Lazy::new(|| {
    parse_stop_video_on_image_switch(std::env::var("KLD_STOP_VIDEO_ON_IMAGE_SWITCH").ok())
});

fn parse_stop_video_on_image_switch(value: Option<String>) -> bool {
    match value.as_deref().map(str::trim).map(str::to_ascii_lowercase) {
        Some(value)
            if matches!(
                value.as_str(),
                "0" | "false" | "no" | "off" | "defer" | "legacy"
            ) =>
        {
            false
        }
        Some(value) if matches!(value.as_str(), "1" | "true" | "yes" | "on" | "immediate") => true,
        _ => true,
    }
}

fn stop_video_on_image_switch() -> bool {
    *STOP_VIDEO_ON_IMAGE_SWITCH
}

pub(crate) fn default_max_publish_fps(profile: VideoFpsProfile) -> Option<u32> {
    match profile {
        VideoFpsProfile::Low => Some(DEFAULT_LOW_POWER_MAX_PUBLISH_FPS),
        VideoFpsProfile::Medium => Some(DEFAULT_MEDIUM_MAX_PUBLISH_FPS),
        VideoFpsProfile::High => Some(DEFAULT_HIGH_MAX_PUBLISH_FPS),
        VideoFpsProfile::Unlimited => None,
    }
}

fn configured_max_publish_fps(profile: VideoFpsProfile) -> Option<u32> {
    if profile != VideoFpsProfile::Low {
        return default_max_publish_fps(profile);
    }

    let Ok(value) = std::env::var("KLD_LOW_POWER_MAX_PUBLISH_FPS") else {
        return default_max_publish_fps(profile);
    };

    let Ok(fps) = value.trim().parse::<u32>() else {
        return default_max_publish_fps(profile);
    };

    if fps == 0 {
        return None;
    }

    Some(fps.min(MAX_CONFIGURED_MAX_PUBLISH_FPS))
}

#[derive(Clone, Copy)]
pub(crate) enum ContentLoadMode {
    Normal,
    Startup,
    NetworkRecovery,
}

pub(crate) struct ContentSwitchRequest {
    pub(crate) name: String,
    pub(crate) path: PathBuf,
    pub(crate) content_type: queue::ContentType,
    pub(crate) batch_id: Option<u64>,
    pub(crate) batch_trigger_time: Option<Instant>,
    pub(crate) shared_image_target: Option<(u32, u32)>,
    pub(crate) transition_override: Option<TransitionOverride>,
    pub(crate) workshop_properties: Option<Arc<serde_json::Map<String, serde_json::Value>>>,
    pub(crate) network_recovery: bool,
    pub(crate) log_prefix: &'static str,
}

pub(crate) struct ContentSwitchContext<'a> {
    pub(crate) metrics: &'a Arc<metrics::PerformanceMetrics>,
    pub(crate) next_session_id: &'a mut u64,
    pub(crate) frame_mailbox: &'a video::LatestFrameMailbox,
    pub(crate) monitor_manager: &'a monitor_manager::MonitorManager,
    pub(crate) renderers: &'a mut HashMap<String, renderer::Renderer>,
    pub(crate) video_players: &'a mut HashMap<String, video::VideoPlayer>,
    pub(crate) pending_video_switches: &'a mut HashMap<String, PendingVideoSwitch>,
    pub(crate) pending_image_video_stops: &'a mut HashMap<String, video::VideoPlayer>,
    pub(crate) pending_video_sessions: &'a PendingVideoSessions,
    pub(crate) image_tx: &'a tokio::sync::mpsc::Sender<LoadedImage>,
    pub(crate) player_tx: &'a crate::main_loop::PlayerReadySender,
    pub(crate) player_event_tx: &'a crate::main_loop::PlayerEventSender,
    pub(crate) shutdown_flag: &'a Arc<AtomicBool>,
    pub(crate) mpv_native_targets: Option<&'a HashMap<String, video::MpvNativeVideoTarget>>,
    pub(crate) mpv_composed_targets: Option<&'a HashMap<String, video::MpvComposedVideoTarget>>,
}

fn resolve_transition_for_output(
    monitor_manager: &monitor_manager::MonitorManager,
    name: &str,
) -> Transition {
    monitor_manager
        .outputs
        .get(name)
        .map(|orchestrator| {
            if matches!(orchestrator.config.transition, Transition::Random) {
                let picked = crate::shaders::ShaderManager::pick_random_transition();
                debug!(
                    "[TRANSITION] {}: Resolved Random transition to: {}",
                    name,
                    picked.name()
                );
                picked
            } else {
                orchestrator.config.transition.clone()
            }
        })
        .unwrap_or_default()
}

/// Helper function to switch wallpaper content for an output.
pub(crate) fn switch_wallpaper_content(
    request: ContentSwitchRequest,
    ctx: ContentSwitchContext<'_>,
) {
    let ContentSwitchRequest {
        name,
        path,
        content_type,
        batch_id,
        batch_trigger_time,
        shared_image_target,
        transition_override,
        workshop_properties,
        network_recovery,
        log_prefix,
    } = request;
    let ContentSwitchContext {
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
    } = ctx;

    // The layer compiler installs procedural sources using the selected output's
    // generation; an older media producer can keep the last wallpaper visible.
    if crate::renderer::is_shader_file(&path) || crate::scene::uses_native_scene(&path) {
        return;
    }

    let config = monitor_manager.get_output_config(&name);
    let canvas = if video::is_gif_path(&path) {
        Some(video::CanvasSource::Gif(video::GifOptions {
            speed: config.map_or(1.0, |config| config.gif_speed),
            repeat: config.is_none_or(|config| config.gif_loop),
        }))
    } else if crate::scene::uses_workshop_renderer(&path) {
        Some(video::CanvasSource::Workshop {
            volume: config.map_or(0, |config| config.web_volume),
            max_size: config.map_or_else(crate::orchestration::default_canvas_max_size, |config| {
                config.canvas_max_size
            }),
            properties: workshop_properties,
        })
    } else {
        video::is_web_path(&path).then_some(video::CanvasSource::Web {
            volume: config.map_or(0, |config| config.web_volume),
            max_size: config.map_or_else(crate::orchestration::default_canvas_max_size, |config| {
                config.canvas_max_size
            }),
        })
    };
    let content_type = if canvas.is_some() {
        queue::ContentType::Video
    } else {
        content_type
    };
    info!("{}: {} -> {:?}", log_prefix, name, path.display());
    debug!(
        "[SWITCH] {}: content_type={:?}, renderer exists={}",
        name,
        content_type,
        renderers.contains_key(&name)
    );
    let mut playlist_blacklist = monitor_manager.external_playlist_blacklist(&name, &path);
    let hold_video = monitor_manager
        .get_output_config(&name)
        .is_some_and(|config| !config.play_during_transition);
    let requires_composed_video = transition_override.is_some()
        || hold_video
        || monitor_manager
            .get_output_config(&name)
            .is_some_and(|config| config.smooth_loop.is_some())
        || renderers
            .get(&name)
            .is_some_and(renderer::Renderer::has_composed_layers)
        || crate::runtime::layer_rules::requires_composition(monitor_manager.layer_rules(), &path);
    let mpv_native_target = mpv_native_targets
        .filter(|_| {
            content_type == queue::ContentType::Video
                && canvas.is_none()
                && !requires_composed_video
        })
        .and_then(|targets| targets.get(&name).cloned());
    let (resolved_transition, transition_asset) = match transition_override {
        Some(TransitionOverride::Asset(asset)) => (Transition::Fade, Some(asset)),
        Some(TransitionOverride::Named(transition)) => (transition, None),
        None => (resolve_transition_for_output(monitor_manager, &name), None),
    };

    if content_type == queue::ContentType::Video
        && !hold_video
        && playlist_blacklist.is_none()
        && renderers.contains_key(&name)
        && video_players.get(&name).is_some_and(|player| {
            player.is_native_experimental_backend()
                && frame_mailbox.accepts_session(&name, player.session_id())
                && std::path::Path::new(player.source_uri()) == path.as_path()
                && monitor_manager.excerpt_request(&name).1.is_none()
                && player.playback_window().is_none()
                && player.restart_native_if_solo(monitor_manager.is_paused() || player.is_paused())
        })
        && let Some(renderer) = renderers.get_mut(&name)
    {
        renderer.active_batch_id = batch_id;
        renderer.batch_start_time = batch_trigger_time;
        renderer.active_transition = resolved_transition;
        renderer.set_content_type(queue::ContentType::Video);
        renderer.switch_content();
        renderer.set_transition_asset(transition_asset);
        frame_mailbox.clear_source(&name);
        pending_video_switches.remove(&name);
        set_pending_video_session(pending_video_sessions, &name, None);
        let player = video_players
            .get(&name)
            .expect("same-source native player was checked above");
        let was_paused = monitor_manager.is_paused() || player.is_paused();
        info!(
            "[NATIVE-REUSE] {} session={}: reused demux/decoder/device/import contexts for same-source switch (paused={})",
            name,
            player.session_id(),
            was_paused
        );
        let prefetch_generation = begin_image_prefetch_generation(&name);
        let prefetch_plan = prefetch::build_plan(monitor_manager, renderers, &name);
        schedule_image_prefetch_plan(&name, prefetch_generation, prefetch_plan, metrics.clone());
        return;
    }

    let session_id = *next_session_id;
    *next_session_id += 1;

    frame_mailbox.clear_source(&name);
    if let Some(old_pending_stop) = pending_image_video_stops.remove(&name) {
        stop_video_player_in_background(name.clone(), old_pending_stop);
    }
    let mut should_prepare_video = false;
    let mut backend_request = video::VideoBackendRequest::Auto;
    let mut broker_start_position_ns = None;
    let mut native_decode_group_id =
        batch_id.map(|batch| monitor_manager.native_decode_group(&name, batch));
    let mut video_render_size = None;
    if let Some(r) = renderers.get_mut(&name) {
        r.clear_shader_wallpaper();
        r.active_batch_id = batch_id;
        r.batch_start_time = batch_trigger_time;
        r.active_transition = resolved_transition.clone();

        if content_type == queue::ContentType::Image {
            let mut prior_video_player = video_players.remove(&name);
            pending_video_switches.remove(&name);
            set_pending_video_session(pending_video_sessions, &name, None);
            r.set_content_type(content_type);
            r.active_image_session_id = session_id;
            r.active_video_session_id = 0;
            r.switch_content();
            r.set_transition_asset(transition_asset);
            let (output_width, output_height) = r.content_size();
            let tile_image = r.tile && r.span_canvas_size().is_none();
            let (target_width, target_height) = shared_image_target
                .filter(|(width, height)| *width >= output_width && *height >= output_height)
                .unwrap_or((output_width, output_height));
            let (target_width, target_height) = r
                .span_canvas_size()
                .unwrap_or((target_width, target_height));

            let name_clone = name.clone();
            let path_clone = path.to_path_buf();
            let tx = image_tx.clone();
            let image_session_id = session_id;
            let shutdown_flag = shutdown_flag.clone();
            let metrics = metrics.clone();
            if let Some(old_video_player) = prior_video_player.take() {
                if stop_video_on_image_switch() {
                    stop_video_player_in_background(name.clone(), old_video_player);
                } else {
                    pending_image_video_stops.insert(name.clone(), old_video_player);
                }
            }

            debug!(
                "[ASSET] {}: Offloading image decode: {} target={}x{} output={}x{} shared_target={}",
                name,
                path.display(),
                target_width,
                target_height,
                output_width,
                output_height,
                shared_image_target.is_some()
            );
            let image_blacklist = playlist_blacklist.take();
            tokio::spawn(async move {
                if shutdown_flag.load(Ordering::SeqCst) || !background::is_accepting_new_work() {
                    debug!(
                        "[ASSET] {}: Skipping image decode because shutdown is in progress",
                        name_clone
                    );
                    return;
                }

                let request_start = Instant::now();
                if let Some(blacklist) = image_blacklist {
                    let path = path_clone.clone();
                    let validation = async {
                        let task = background::spawn_blocking_tracked_wait(
                            BackgroundWorkKind::ImageDecode,
                            move || super::check_playlist_blacklist(&path, &blacklist),
                        )
                        .await
                        .ok_or_else(|| anyhow::anyhow!("Image preparation is shutting down"))?;
                        task.await?
                    }
                    .await;
                    if let Err(error) = validation {
                        report_image_failure(&tx, name_clone, image_session_id, path_clone, error)
                            .await;
                        return;
                    }
                }
                let tile_target = if tile_image {
                    crate::image::runtime_probe::probe_descriptor(
                        &path_clone,
                        BackgroundWorkKind::ImageDecode,
                    )
                    .await
                    .ok()
                    .flatten()
                    .map(|descriptor| (descriptor.width, descriptor.height))
                } else {
                    None
                };
                let (prepare_width, prepare_height) =
                    tile_target.unwrap_or((target_width, target_height));
                // Reserve before preparing pixels; waiting senders must not
                // hold uncharged decoded buffers outside the channel budget.
                let reserved_bytes = crate::image::runtime_probe::probe_descriptor(
                    &path_clone,
                    BackgroundWorkKind::ImageDecode,
                )
                .await
                .ok()
                .flatten()
                .map(|descriptor| {
                    crate::image::runtime_cache::prepared_target_dimensions_from_descriptor(
                        &descriptor,
                        prepare_width,
                        prepare_height,
                    )
                })
                .map(|(width, height)| width as usize * height as usize * 4)
                .unwrap_or(256 * 1024 * 1024);
                let byte_permit = crate::image::channel_budget::acquire(reserved_bytes).await;
                let decode_result = if byte_permit.is_none() {
                    Err(anyhow::anyhow!(
                        "prepared image reservation exceeds the image-channel budget ({reserved_bytes} bytes)"
                    ))
                } else {
                    request_prepared_image_payload(
                        &path_clone,
                        prepare_width,
                        prepare_height,
                        BackgroundWorkKind::ImageDecode,
                        reserved_bytes,
                        &metrics,
                    )
                    .await
                };

                if shutdown_flag.load(Ordering::SeqCst) || !background::is_accepting_new_work() {
                    debug!(
                        "[ASSET] {}: Discarding decoded image because shutdown is in progress",
                        name_clone
                    );
                    return;
                }

                // Send decoded image (or error) to channel
                match decode_result {
                    Ok(mut payload) => {
                        let observed_total = request_start.elapsed();
                        payload.profile.permit_wait =
                            observed_total.saturating_sub(payload.profile.cpu_duration());
                        if let Err(e) = tx
                            .send(LoadedImage {
                                name: name_clone.clone(),
                                session_id: image_session_id,
                                shared_digest: shared_image_target
                                    .map(|_| *blake3::hash(&payload.data).as_bytes()),
                                data: Some(payload.data),
                                width: payload.width,
                                height: payload.height,
                                profile: Some(payload.profile),
                                _path: path_clone,
                                _byte_permit: byte_permit,
                            })
                            .await
                        {
                            debug!(
                                "[ASSET] {}: Failed to send decoded image (channel closed): {}",
                                name_clone, e
                            );
                        }
                    }
                    Err(error) => {
                        report_image_failure(&tx, name_clone, image_session_id, path_clone, error)
                            .await;
                    }
                }
            });
        } else {
            backend_request = video::VideoBackendRequest::Auto;
            video_render_size = Some(r.content_size());
            if let Some((peer_name, peer_player)) = video_players
                .iter()
                .find(|(output, player)| {
                    output.as_str() != name.as_str()
                        && monitor_manager.shares_playback_with(&name, output)
                        && monitor_manager
                            .outputs
                            .get(output.as_str())
                            .and_then(|o| o.current_path.as_deref())
                            .is_some_and(|p| p == path.as_path())
                        && std::path::Path::new(player.source_uri()) == path.as_path()
                        && player.playback_window() == monitor_manager.excerpt_request(&name).0
                        && player.current_position_ns().is_some()
                })
                .map(|(output, player)| (output.clone(), player))
            {
                broker_start_position_ns = peer_player.current_position_ns();
                native_decode_group_id = peer_player
                    .native_decode_group_id()
                    .or(native_decode_group_id);
                metrics.record_shared_broker_hit();
                debug!(
                    "[VIDEO] {}: Shared broker prototype hit via peer {} (start_position_ms={:.1})",
                    name,
                    peer_name,
                    broker_start_position_ns.unwrap_or(0) as f64 / 1_000_000.0
                );
            } else {
                metrics.record_shared_broker_miss();
            }
            set_pending_video_session(pending_video_sessions, &name, Some(session_id));
            pending_video_switches.insert(
                name.clone(),
                PendingVideoSwitch {
                    session_id,
                    batch_id,
                    batch_trigger_time,
                    transition: resolved_transition,
                    transition_asset,
                    hold_video,
                    has_mpv_overlay_target: mpv_native_target.is_some(),
                },
            );
            should_prepare_video = true;
        }
    } else {
        set_pending_video_session(pending_video_sessions, &name, None);
        pending_video_switches.remove(&name);
        if let Some(vp) = video_players.remove(&name) {
            stop_video_player_in_background(name.to_string(), vp);
        }
        warn!(
            "[SWITCH] {}: Skipping content switch because renderer no longer exists",
            name
        );
    }

    if content_type == queue::ContentType::Video && should_prepare_video {
        debug!(
            "[TRANSITION] {}: Preparing deferred video player (session_id={})",
            name, session_id
        );
        let volume = monitor_manager
            .outputs
            .get(&name)
            .map(|o| o.config.volume as f64 / 100.0)
            .unwrap_or_else(|| {
                warn!(
                    "[VIDEO] {}: Missing output config while creating player; defaulting volume to 0",
                    name
                );
                0.0
            });
        let max_publish_fps = monitor_manager
            .outputs
            .get(&name)
            .and_then(|output| configured_max_publish_fps(output.config.video_fps));
        let mpv_composed_target = mpv_composed_targets
            .and_then(|targets| targets.get(&name).cloned())
            .map(|target| {
                if let Some((width, height)) = video_render_size {
                    target.resized(width, height)
                } else {
                    target
                }
            });
        create_and_start_video_player(
            VideoPlayerStartRequest {
                network_recovery,
                path: path.clone(),
                canvas,
                playlist_blacklist,
                output_name: name.clone(),
                session_id,
                volume,
                backend_request,
                decode_group_id: native_decode_group_id,
                start_position_ns: broker_start_position_ns,
                playback_window: monitor_manager.excerpt_request(&name).0,
                excerpt_length: monitor_manager.excerpt_request(&name).1,
                max_publish_fps,
                render_size: video_render_size,
                mpv_native_target,
                mpv_composed_target,
            },
            VideoPlayerStartContext {
                frame_mailbox,
                player_tx,
                player_event_tx,
                metrics: metrics.clone(),
                pending_video_sessions: pending_video_sessions.clone(),
                shutdown_flag: shutdown_flag.clone(),
            },
        );
    }

    let prefetch_generation = begin_image_prefetch_generation(&name);
    let prefetch_plan = prefetch::build_plan(monitor_manager, renderers, &name);
    schedule_image_prefetch_plan(&name, prefetch_generation, prefetch_plan, metrics.clone());
}

async fn report_image_failure(
    tx: &tokio::sync::mpsc::Sender<LoadedImage>,
    name: String,
    session_id: u64,
    path: PathBuf,
    error: anyhow::Error,
) {
    error!("Failed to prepare image {}: {error}", path.display());
    let _ = tx
        .send(LoadedImage {
            name,
            session_id,
            data: None,
            shared_digest: None,
            width: 0,
            height: 0,
            profile: None,
            _path: path,
            _byte_permit: None,
        })
        .await;
}

#[cfg(test)]
mod tests;
