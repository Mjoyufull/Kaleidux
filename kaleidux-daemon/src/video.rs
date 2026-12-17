use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app as gst_app;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use tracing::{debug, info, warn};

use crate::metrics::PerformanceMetrics;
pub(crate) use capabilities::set_renderer_vendor;

#[path = "video/capabilities.rs"]
mod capabilities;
#[path = "video/import_caps.rs"]
pub(crate) mod import_caps;
pub(crate) use capabilities::chroma_plane_extent;
pub use capabilities::{
    VideoBackendKind, VideoBackendRequest, VideoCapabilities, VideoMode, caps_ladder_labels,
    configure_hw_decoders, current_video_capabilities, detect_video_capabilities,
    enabled_video_backend_labels, get_video_backend_request, get_video_mode,
    mpv_backend_is_explicitly_forced, p010_sampling_supported, refresh_video_capabilities,
    resolve_video_backend_request, set_p010_sampling_supported, set_video_backend_request,
    set_video_mode, validate_selected_video_mode, validate_video_mode_backend,
    video_backend_feature, video_backend_is_enabled,
};
use capabilities::{build_video_sink_caps, is_nvcodec_decoder_factory};

/// Auto can enter appsink after the preferred decoder fails. Initialize it
/// once before building a pipeline, including when concurrent loads fall back.
pub fn initialize_appsink() -> anyhow::Result<std::time::Duration> {
    static INITIALIZED: std::sync::OnceLock<Result<std::time::Duration, String>> =
        std::sync::OnceLock::new();
    INITIALIZED
        .get_or_init(|| {
            let initialize = || -> anyhow::Result<std::time::Duration> {
                let started = std::time::Instant::now();
                gst::init()?;
                if crate::observability::trace_all::trace_all_enabled() {
                    gst::log::set_active(true);
                    gst::log::set_default_threshold(gst::DebugLevel::Trace);
                    info!("[TRACE5] GStreamer debug threshold set to TRACE");
                }
                configure_hw_decoders();
                validate_selected_video_mode(get_video_mode())?;
                let elapsed = started.elapsed();
                info!(
                    "GStreamer initialized for video in {:.1}ms.",
                    elapsed.as_secs_f64() * 1_000.0
                );
                Ok(elapsed)
            };
            initialize().map_err(|error| format!("{error:#}"))
        })
        .as_ref()
        .copied()
        .map_err(|error| anyhow::anyhow!("{error}"))
}

#[path = "video/bus.rs"]
mod bus;
use bus::BusWatchHandle;
pub use bus::shutdown_bus_dispatcher;
#[path = "video/appsink.rs"]
mod appsink;
#[path = "video/appsink_vaapi.rs"]
mod appsink_vaapi;
#[path = "video/vaapi_layout.rs"]
mod vaapi_layout;
pub(crate) use appsink_vaapi::report_import_failure as report_appsink_p010_import_failure;
#[path = "video/appsink_pool.rs"]
mod appsink_pool;
#[path = "video/dmabuf.rs"]
mod dmabuf;
#[path = "video/drm_syncobj.rs"]
pub(crate) mod drm_syncobj;
#[cfg(feature = "backend-mpv")]
#[path = "video/mpv_backend.rs"]
mod mpv_backend;
#[cfg(not(feature = "backend-mpv"))]
#[path = "video/mpv_backend_disabled.rs"]
mod mpv_backend;
#[cfg(feature = "backend-mpv")]
#[path = "video/mpv_native.rs"]
mod mpv_native;
#[cfg(not(feature = "backend-mpv"))]
#[path = "video/mpv_native_disabled.rs"]
mod mpv_native;
#[cfg(feature = "backend-ffmpeg")]
#[path = "video/native_backend.rs"]
mod native_backend;
#[cfg(not(feature = "backend-ffmpeg"))]
#[path = "video/native_backend_disabled.rs"]
mod native_backend;
pub use appsink::frame_decode_path_label;
pub(crate) use mpv_native::MpvRenderApiRequest;
pub use mpv_native::{MpvComposedVideoTarget, MpvNativeVideoTarget};
#[path = "video/excerpts.rs"]
mod excerpts;

#[path = "video/gif.rs"]
mod gif;
pub(crate) use gif::{GifOptions, is_gif_path};
#[path = "video/canvas.rs"]
mod canvas;
pub(crate) use canvas::CanvasSource;
#[path = "video/web.rs"]
mod web;
pub(crate) use web::is_web_path;

#[path = "video/lifecycle.rs"]
mod lifecycle;
pub use lifecycle::{AppsinkQueueLevels, VideoPrebufferProfile, VideoPrebufferResult};
#[path = "video/libva_env.rs"]
mod libva_env;
pub use libva_env::sanitize_libva_driver_env_for_gstreamer;

#[path = "video/frame.rs"]
mod frame;
#[path = "video/frame_gl.rs"]
mod frame_gl;
#[path = "video/frame_mailbox.rs"]
mod frame_mailbox;
pub use frame::{
    DrmSyncobjFrame, NativeCudaFrame, NativeDmaBufFrame, NativeDmaBufNv12, NativeDmaBufObject,
    NativeDmaBufPlane, VideoChromaSiting, VideoColorMatrix, VideoColorMetadata,
    VideoColorPrimaries, VideoColorRange, VideoContentLightMetadata, VideoCropRect, VideoGeometry,
    VideoMasteringMetadata, VideoRotation, VideoTransfer,
};
pub use frame::{PlayerEvent, PlayerEventKind, VideoFrame, VideoFrameFormat, VideoFrameStorage};
pub(crate) use frame_gl::GlExternalFrame;
pub use frame_mailbox::LatestFrameMailbox;
pub(crate) use native_backend::report_native_cuda_import_failure;
pub use native_backend::{NativeDecoderApi, NativePathTier};
pub(crate) use native_backend::{
    report_native_p010_import_failure, report_native_surface_import_failure,
};

pub(super) fn env_flag_enabled(key: &str) -> bool {
    std::env::var_os(key)
        .and_then(|value| value.into_string().ok())
        .map(|value| {
            matches!(
                value.trim().to_ascii_lowercase().as_str(),
                "1" | "true" | "yes" | "on"
            )
        })
        .unwrap_or(false)
}

fn cuda_layout_log_every_frame_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| env_flag_enabled("KLD_TRACE_VIDEO_LAYOUT_EVERY_FRAME"))
}

fn prefer_videoinfo_cuda_layout_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| env_flag_enabled("KLD_CUDA_LAYOUT_PREFER_VIDEOINFO"))
}

fn appsink_sync_enabled() -> bool {
    if env_flag_enabled("KLD_APPSINK_UNSYNC") {
        return false;
    }
    match std::env::var("KLD_APPSINK_SYNC") {
        Ok(value) => !matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "0" | "false" | "no" | "off"
        ),
        Err(_) => true,
    }
}

fn audio_enabled_for_volume(volume: f64) -> bool {
    volume > f64::EPSILON
}

fn playbin_flags_for_volume(volume: f64) -> &'static str {
    if audio_enabled_for_volume(volume) {
        "video+audio"
    } else {
        "video"
    }
}

fn build_video_uri(uri: &str) -> anyhow::Result<String> {
    if uri.contains("://") {
        return Ok(uri.to_string());
    }

    let path = std::path::Path::new(uri);
    let abs_path = if path.is_absolute() {
        path.to_path_buf()
    } else {
        std::env::current_dir()?.join(path)
    };

    gst::glib::filename_to_uri(&abs_path, None)
        .map(|uri| uri.to_string())
        .map_err(anyhow::Error::from)
}

fn should_abort_appsink_sample(
    accept_samples: &AtomicBool,
    callback_stop_logged: &AtomicBool,
    source_id: &str,
) -> bool {
    if accept_samples.load(Ordering::SeqCst) {
        return false;
    }

    if !callback_stop_logged.swap(true, Ordering::SeqCst) {
        debug!(
            "[VIDEO] {}: Stopping appsink sample processing for superseded player",
            source_id
        );
    }

    true
}

const NEVER_PUBLISHED_NS: u64 = u64::MAX;
static BATTERY_PUBLISH_INTERVAL_NS: AtomicU64 = AtomicU64::new(0);

pub(crate) fn set_battery_publish_fps(fps: Option<u32>) {
    BATTERY_PUBLISH_INTERVAL_NS.store(
        publish_interval_ns(fps).unwrap_or_default(),
        Ordering::Relaxed,
    );
}

fn publish_interval_ns(max_publish_fps: Option<u32>) -> Option<u64> {
    let fps = max_publish_fps?;
    if fps == 0 {
        return None;
    }
    Some(1_000_000_000u64 / fps as u64)
}

fn should_publish_now(last_publish_ns: &AtomicU64, interval_ns: Option<u64>, now_ns: u64) -> bool {
    let interval_ns = interval_ns
        .unwrap_or_default()
        .max(BATTERY_PUBLISH_INTERVAL_NS.load(Ordering::Relaxed));
    if interval_ns == 0 {
        return true;
    }
    let previous = last_publish_ns.load(Ordering::Relaxed);
    if previous != NEVER_PUBLISHED_NS && now_ns.saturating_sub(previous) < interval_ns {
        return false;
    }
    last_publish_ns.store(now_ns, Ordering::Relaxed);
    true
}

#[path = "video/pipeline_config.rs"]
mod pipeline_config;
use pipeline_config::{build_publish_rate_filter, configure_pipeline_element};

#[cfg(test)]
#[path = "video/test_support.rs"]
pub(crate) mod test_support;
#[cfg(test)]
#[path = "video/tests.rs"]
mod tests;

pub struct VideoPlayer {
    source_uri: String,
    pub pipeline: Option<gst::Element>,
    appsink: Option<gst_app::AppSink>,
    mpv: Option<mpv_backend::MpvPlayer>,
    native: Option<native_backend::NativePlayer>,
    canvas: Option<canvas::CanvasPlayer>,
    backend_kind: VideoBackendKind,
    is_running: Arc<AtomicBool>,
    bus_watch: Option<BusWatchHandle>,
    frame_mailbox: LatestFrameMailbox,
    player_event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
    source_id: Arc<String>,
    session_id: u64,
    start_time: std::time::Instant,
    first_frame_logged: Arc<AtomicBool>,
    decode_path_logged: Arc<AtomicBool>,
    accept_samples: Arc<AtomicBool>,
    pending_start_position_ns: Option<u64>,
    playback_window: Option<crate::media_source::PlaybackWindow>,
    appsink_import_recovery_enabled: bool,
}

impl VideoPlayer {
    pub(crate) fn uses_canvas_inputs(&self) -> bool {
        matches!(
            self.backend_kind,
            VideoBackendKind::Web | VideoBackendKind::Workshop
        )
    }

    pub(crate) fn apply_web_inputs(&self, _input: &kaleidux_common::LayerInputs) {
        #[cfg(feature = "wallpaper-web")]
        if self.uses_canvas_inputs()
            && let Some(canvas) = &self.canvas
        {
            canvas.apply_web_inputs(_input);
        }
    }

    pub(crate) fn web_state(&self, _output: String) -> Option<kaleidux_common::WebState> {
        #[cfg(feature = "wallpaper-web")]
        if self.uses_canvas_inputs()
            && let Some(canvas) = &self.canvas
        {
            return Some(canvas.web_state(_output));
        }
        None
    }

    pub(crate) fn apply_web_state(
        &self,
        _properties: &serde_json::Map<String, serde_json::Value>,
        _volume: Option<u8>,
    ) {
        #[cfg(feature = "wallpaper-web")]
        if self.uses_canvas_inputs()
            && let Some(canvas) = &self.canvas
        {
            canvas.apply_web_state(_properties, _volume);
        }
    }

    pub(crate) fn web_wheel(&self, _position: [f32; 2], _delta: f32) {
        #[cfg(feature = "wallpaper-web")]
        if self.uses_canvas_inputs()
            && let Some(canvas) = &self.canvas
        {
            canvas.web_wheel(_position, _delta);
        }
    }

    pub(crate) fn uses_mpv(&self) -> bool {
        self.backend_kind == VideoBackendKind::Mpv
    }

    fn backend_label(&self) -> &'static str {
        match self.backend_kind {
            VideoBackendKind::Appsink => "appsink",
            VideoBackendKind::Mpv => "mpv",
            VideoBackendKind::Ffmpeg => "ffmpeg",
            VideoBackendKind::Gif => "gif",
            VideoBackendKind::Web => "web",
            VideoBackendKind::Workshop => "workshop",
        }
    }

    fn log_backend_snapshot(&self, phase: &str) {
        let sink_factory = self
            .appsink
            .as_ref()
            .map(|sink| sink.upcast_ref::<gst::Element>())
            .and_then(|sink| sink.factory())
            .map(|factory| factory.name().to_string())
            .unwrap_or_else(|| "unknown".to_string());
        info!(
            "[VIDEO-BACKEND] {} phase={} session={} backend={} sink={} pipeline={}",
            self.source_id,
            phase,
            self.session_id,
            self.backend_label(),
            sink_factory,
            self.pipeline
                .as_ref()
                .map(|pipeline| pipeline.name().to_string())
                .unwrap_or_else(|| self.backend_label().to_string())
        );
    }

    pub fn new(
        source: &crate::media_source::PlaybackSource,
        source_id: Arc<String>,
        session_id: u64,
        volume: f64,
        frame_mailbox: LatestFrameMailbox,
        player_event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
        metrics: Arc<PerformanceMetrics>,
        backend_request: VideoBackendRequest,
        decode_group_id: Option<u64>,
        max_publish_fps: Option<u32>,
        render_size: Option<(u32, u32)>,
        mpv_native_target: Option<MpvNativeVideoTarget>,
        mpv_composed_target: Option<MpvComposedVideoTarget>,
        playback_window: Option<crate::media_source::PlaybackWindow>,
    ) -> anyhow::Result<Self> {
        let uri = source.uri.as_str();
        let creation_start = std::time::Instant::now();
        let mut resolved_backend_request = resolve_video_backend_request(backend_request);
        capabilities::validate_video_mode_backend(get_video_mode(), resolved_backend_request)?;
        let backend_is_explicitly_forced = backend_is_explicitly_forced(backend_request);
        if !video_backend_is_enabled(resolved_backend_request) {
            anyhow::bail!(
                "video backend '{}' is disabled in this build (required Cargo feature: {}; enabled backends: {:?})",
                match resolved_backend_request {
                    VideoBackendRequest::Auto => "auto",
                    VideoBackendRequest::ForceAppsink => "appsink",
                    VideoBackendRequest::ForceMpv => "mpv",
                    VideoBackendRequest::ForceFfmpeg => "ffmpeg",
                },
                video_backend_feature(resolved_backend_request),
                enabled_video_backend_labels(),
            );
        }
        if matches!(resolved_backend_request, VideoBackendRequest::ForceFfmpeg) {
            let native_result = Self::new_native(
                source,
                source_id.clone(),
                session_id,
                volume,
                frame_mailbox.clone(),
                player_event_tx.clone(),
                metrics.clone(),
                decode_group_id,
                max_publish_fps,
                creation_start,
                playback_window,
            );
            match native_result {
                // Asynchronous initialization is checked by prebuffer before
                // content/video_start commits an automatic backend choice.
                Ok(player) => return Ok(player),
                Err(error) if !backend_is_explicitly_forced => {
                    if video_backend_is_enabled(VideoBackendRequest::ForceMpv) {
                        warn!(
                            "[VIDEO] {}: default FFmpeg backend unavailable ({error:#}); falling back to mpv",
                            source_id
                        );
                        resolved_backend_request = VideoBackendRequest::ForceMpv;
                    } else if video_backend_is_enabled(VideoBackendRequest::ForceAppsink) {
                        warn!(
                            "[VIDEO] {}: default FFmpeg backend unavailable ({error:#}); falling back to appsink",
                            source_id
                        );
                        resolved_backend_request = VideoBackendRequest::ForceAppsink;
                    } else {
                        return Err(error);
                    }
                }
                Err(error) => return Err(error),
            }
        }
        if matches!(resolved_backend_request, VideoBackendRequest::ForceMpv) {
            let mpv_result = Self::new_mpv(
                source,
                source_id.clone(),
                session_id,
                volume,
                frame_mailbox.clone(),
                player_event_tx.clone(),
                metrics.clone(),
                max_publish_fps,
                render_size,
                mpv_native_target.clone(),
                mpv_composed_target.clone(),
                creation_start,
                playback_window,
            );
            match mpv_result {
                Ok(player) => return Ok(player),
                Err(error)
                    if !backend_is_explicitly_forced
                        && !mpv_backend_is_explicitly_forced()
                        && video_backend_is_enabled(VideoBackendRequest::ForceAppsink) =>
                {
                    warn!(
                        "[VIDEO] {}: default mpv backend unavailable ({error:#}); falling back to appsink",
                        source_id
                    )
                }
                Err(error) => return Err(error),
            }
        }

        metrics.record_gstreamer_init(initialize_appsink()?);
        // A remote stream can stall in playbin3 before producing its first
        // frame even when the same URI is playable through playbin. Preserve
        // normal selection and try the compatible pipeline on network recovery.
        let pipeline_name =
            if source.network_recovery && gst::ElementFactory::find("playbin").is_some() {
                "playbin"
            } else if gst::ElementFactory::find("playbin3").is_some() {
                "playbin3"
            } else if gst::ElementFactory::find("playbin").is_some() {
                "playbin"
            } else {
                anyhow::bail!("Neither playbin nor playbin3 is available");
            };
        let pipeline = gst::ElementFactory::make(pipeline_name)
            .name("playbin")
            .build()?;
        info!(
            "[VIDEO] {}: GStreamer pipeline factory={} network_recovery={}",
            source_id, pipeline_name, source.network_recovery
        );

        let audio_enabled = audio_enabled_for_volume(volume);
        pipeline.set_property_from_str("flags", playbin_flags_for_volume(volume));
        pipeline.set_property("message-forward", true);
        let http_source = source.clone();
        pipeline.connect("source-setup", false, move |values| {
            if let Ok(source) = values[1].get::<gst::Element>() {
                if source.find_property("user-agent").is_some() {
                    source.set_property("user-agent", http_source.user_agent());
                }
                if !http_source.headers.is_empty()
                    && source
                        .find_property("extra-headers")
                        .is_some_and(|property| {
                            property.value_type() == gst::Structure::static_type()
                        })
                {
                    let mut headers = gst::Structure::new_empty("http-headers");
                    for (name, value) in http_source.extra_headers() {
                        headers.set(name, value);
                    }
                    if headers.n_fields() != 0 {
                        source.set_property("extra-headers", headers);
                    }
                }
                if source
                    .find_property("timeout")
                    .is_some_and(|property| property.value_type() == u32::static_type())
                {
                    source.set_property("timeout", 10u32);
                }
            }
            None
        });
        if crate::media_policy::streamed() {
            // Applies if the source enables buffering; local-file appsink
            // frame queues already stay at one buffer in either policy.
            pipeline.set_property("buffer-size", 4 * 1024 * 1024i32);
            pipeline.set_property("buffer-duration", 500_000_000i64);
        }
        if !audio_enabled {
            pipeline.set_property("mute", true);
            pipeline.set_property("volume", 0.0f64);
        }
        if pipeline_name == "playbin3" {
            pipeline.set_property("instant-uri", true);
        }
        if let Some(video_filter) = build_publish_rate_filter(source_id.as_ref(), max_publish_fps) {
            pipeline.set_property("video-filter", &video_filter);
        }

        let full_uri = build_video_uri(uri)?;
        info!("Setting video URI: {}", full_uri);
        pipeline.set_property("uri", &full_uri);
        let tune_source_id = source_id.clone();
        let _ = pipeline.connect("element-setup", false, move |values| {
            if let Ok(element) = values[1].get::<gst::Element>() {
                configure_pipeline_element(tune_source_id.as_ref(), audio_enabled, &element);
            }
            None
        });

        let first_frame_logged = Arc::new(AtomicBool::new(false));
        let decode_path_logged = Arc::new(AtomicBool::new(false));
        let accept_samples = Arc::new(AtomicBool::new(true));
        let mode = get_video_mode();
        let capabilities = current_video_capabilities();
        let caps_ladder = caps_ladder_labels(mode, &capabilities);
        let caps = build_video_sink_caps(mode, &capabilities);
        anyhow::ensure!(
            !caps.is_empty(),
            "--video-mode {} has no importable formats on the selected renderer; use auto/cpu or select a compatible Vulkan adapter",
            mode.cli_label()
        );

        let appsink_import_recovery_enabled = mode == VideoMode::Auto
            && caps
                .iter_with_features()
                .any(|(_, features)| features.contains("memory:DMABuf"));
        let appsink = Self::configure_appsink(
            &pipeline,
            &source_id,
            session_id,
            &frame_mailbox,
            &metrics,
            creation_start,
            &caps,
            &caps_ladder,
            first_frame_logged.clone(),
            decode_path_logged.clone(),
            accept_samples.clone(),
            max_publish_fps,
        )?;
        let backend_kind = VideoBackendKind::Appsink;

        metrics.record_video_backend_session(backend_kind);
        if matches!(resolved_backend_request, VideoBackendRequest::ForceAppsink) {
            debug!(
                "[VIDEO] {}: using requested appsink/WGPU backend",
                source_id
            );
        }

        let player = Self {
            source_uri: source.uri.clone(),
            pipeline: Some(pipeline),
            appsink: Some(appsink),
            mpv: None,
            native: None,
            canvas: None,
            backend_kind,
            is_running: Arc::new(AtomicBool::new(false)),
            bus_watch: None,
            frame_mailbox,
            player_event_tx,
            source_id,
            session_id,
            start_time: creation_start,
            first_frame_logged,
            decode_path_logged,
            accept_samples,
            pending_start_position_ns: None,
            playback_window,
            appsink_import_recovery_enabled,
        };
        player.log_backend_snapshot("created");
        Ok(player)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_mpv(
        source: &crate::media_source::PlaybackSource,
        source_id: Arc<String>,
        session_id: u64,
        volume: f64,
        frame_mailbox: LatestFrameMailbox,
        player_event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
        metrics: Arc<PerformanceMetrics>,
        max_publish_fps: Option<u32>,
        render_size: Option<(u32, u32)>,
        mpv_native_target: Option<MpvNativeVideoTarget>,
        mpv_composed_target: Option<MpvComposedVideoTarget>,
        creation_start: std::time::Instant,
        playback_window: Option<crate::media_source::PlaybackWindow>,
    ) -> anyhow::Result<Self> {
        let mpv = mpv_backend::MpvPlayer::new(
            source,
            source_id.clone(),
            session_id,
            volume,
            frame_mailbox.clone(),
            player_event_tx.clone(),
            metrics.clone(),
            max_publish_fps,
            render_size,
            mpv_native_target,
            mpv_composed_target,
            creation_start,
            playback_window,
        )?;
        let backend_kind = VideoBackendKind::Mpv;
        metrics.record_video_backend_session(backend_kind);
        let player = Self {
            source_uri: source.uri.clone(),
            pipeline: None,
            appsink: None,
            mpv: Some(mpv),
            native: None,
            canvas: None,
            backend_kind,
            is_running: Arc::new(AtomicBool::new(false)),
            bus_watch: None,
            frame_mailbox,
            player_event_tx,
            source_id,
            session_id,
            start_time: creation_start,
            first_frame_logged: Arc::new(AtomicBool::new(false)),
            decode_path_logged: Arc::new(AtomicBool::new(false)),
            accept_samples: Arc::new(AtomicBool::new(true)),
            pending_start_position_ns: None,
            playback_window,
            appsink_import_recovery_enabled: false,
        };
        player.log_backend_snapshot("created");
        Ok(player)
    }

    #[allow(clippy::too_many_arguments)]
    fn new_native(
        source: &crate::media_source::PlaybackSource,
        source_id: Arc<String>,
        session_id: u64,
        volume: f64,
        frame_mailbox: LatestFrameMailbox,
        player_event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
        metrics: Arc<PerformanceMetrics>,
        decode_group_id: Option<u64>,
        max_publish_fps: Option<u32>,
        creation_start: std::time::Instant,
        playback_window: Option<crate::media_source::PlaybackWindow>,
    ) -> anyhow::Result<Self> {
        let native = native_backend::NativePlayer::new(
            source,
            source_id.clone(),
            session_id,
            volume,
            frame_mailbox.clone(),
            player_event_tx.clone(),
            metrics.clone(),
            decode_group_id,
            max_publish_fps,
            creation_start,
            playback_window,
        )?;
        let backend_kind = VideoBackendKind::Ffmpeg;
        metrics.record_video_backend_session(backend_kind);
        let player = Self {
            source_uri: source.uri.clone(),
            pipeline: None,
            appsink: None,
            mpv: None,
            native: Some(native),
            canvas: None,
            backend_kind,
            is_running: Arc::new(AtomicBool::new(false)),
            bus_watch: None,
            frame_mailbox,
            player_event_tx,
            source_id,
            session_id,
            start_time: creation_start,
            first_frame_logged: Arc::new(AtomicBool::new(false)),
            decode_path_logged: Arc::new(AtomicBool::new(false)),
            accept_samples: Arc::new(AtomicBool::new(true)),
            pending_start_position_ns: None,
            playback_window,
            appsink_import_recovery_enabled: false,
        };
        player.log_backend_snapshot("created");
        Ok(player)
    }

    pub(crate) fn new_canvas(
        path: &std::path::Path,
        source_id: Arc<String>,
        session_id: u64,
        frame_mailbox: LatestFrameMailbox,
        player_event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
        kind: CanvasSource,
        size: Option<(u32, u32)>,
        fps: Option<u32>,
    ) -> anyhow::Result<Self> {
        let backend_kind = kind.backend();
        let canvas = canvas::CanvasPlayer::open(
            path.to_owned(),
            Arc::from(source_id.as_str()),
            session_id,
            frame_mailbox.clone(),
            kind,
            size,
            fps,
            player_event_tx.clone(),
        )?;
        let player = Self {
            source_uri: path.to_string_lossy().into_owned(),
            pipeline: None,
            appsink: None,
            mpv: None,
            native: None,
            canvas: Some(canvas),
            backend_kind,
            is_running: Arc::new(AtomicBool::new(false)),
            bus_watch: None,
            frame_mailbox,
            player_event_tx,
            source_id,
            session_id,
            start_time: std::time::Instant::now(),
            first_frame_logged: Arc::new(AtomicBool::new(false)),
            decode_path_logged: Arc::new(AtomicBool::new(false)),
            accept_samples: Arc::new(AtomicBool::new(true)),
            pending_start_position_ns: None,
            playback_window: None,
            appsink_import_recovery_enabled: false,
        };
        player.log_backend_snapshot("created");
        Ok(player)
    }

    pub(crate) fn canvas_kind(&self) -> Option<&'static str> {
        self.canvas.as_ref().map(|_| self.backend_label())
    }

    pub(crate) fn native_decode_group_id(&self) -> Option<u64> {
        #[cfg(feature = "backend-ffmpeg")]
        {
            self.native.as_ref().map(|player| player.decode_group_id())
        }
        #[cfg(not(feature = "backend-ffmpeg"))]
        {
            None
        }
    }

    pub(crate) fn needs_appsink_import_retry(&self) -> bool {
        self.appsink_import_recovery_enabled && import_caps::appsink_import_failed()
    }

    pub fn is_appsink_backend(&self) -> bool {
        self.backend_kind == VideoBackendKind::Appsink
    }

    pub fn is_native_experimental_backend(&self) -> bool {
        self.backend_kind == VideoBackendKind::Ffmpeg
    }

    pub fn request_video_frame(&self) {
        if let Some(native) = self.native.as_ref() {
            native.request_frame();
        }
    }

    pub fn source_uri(&self) -> &str {
        &self.source_uri
    }

    pub fn renders_natively(&self) -> bool {
        if let Some(mpv) = self.mpv.as_ref() {
            return mpv.renders_natively();
        }
        false
    }
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    pub fn current_position_ns(&self) -> Option<u64> {
        if let Some(canvas) = &self.canvas {
            return Some(canvas.position_ns());
        }
        if let Some(native) = self.native.as_ref() {
            return Some(native.current_position_ns());
        }
        if let Some(mpv) = self.mpv.as_ref() {
            return mpv.current_position_ns();
        }
        self.pipeline
            .as_ref()?
            .query_position::<gst::ClockTime>()
            .map(gst::ClockTime::nseconds)
    }

    pub fn seek_to_position_ns(&self, position_ns: u64) -> anyhow::Result<()> {
        if let Some(native) = self.native.as_ref() {
            native.seek_to_position_ns(position_ns);
            return Ok(());
        }
        if position_ns == 0 {
            return Ok(());
        }
        if let Some(mpv) = self.mpv.as_ref() {
            return mpv.seek_to_position_ns(position_ns);
        }
        self.pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for seek"))?
            .seek_simple(
                gst::SeekFlags::FLUSH | gst::SeekFlags::KEY_UNIT | gst::SeekFlags::ACCURATE,
                gst::ClockTime::from_nseconds(position_ns),
            )?;
        Ok(())
    }

    pub fn set_start_position_ns(&mut self, position_ns: u64) {
        self.pending_start_position_ns = (position_ns > 0).then_some(position_ns);
    }

    pub fn has_active_peer_subscribers(&self) -> bool {
        #[cfg(feature = "backend-ffmpeg")]
        if let Some(native) = self.native.as_ref() {
            return native.has_active_peer_subscribers();
        }
        false
    }

    pub fn restart_native_if_solo(&self, _paused: bool) -> bool {
        #[cfg(feature = "backend-ffmpeg")]
        if let Some(native) = self.native.as_ref() {
            return native.restart_if_solo(_paused);
        }
        false
    }

    pub fn is_paused(&self) -> bool {
        if let Some(canvas) = &self.canvas {
            return canvas.paused();
        }
        #[cfg(feature = "backend-ffmpeg")]
        if let Some(native) = self.native.as_ref() {
            return native.is_paused();
        }
        false
    }
}

pub fn backend_is_explicitly_forced(request: VideoBackendRequest) -> bool {
    request != VideoBackendRequest::Auto
        || get_video_backend_request() != VideoBackendRequest::Auto
        || get_video_mode() != VideoMode::Auto
}

pub fn candidate_video_backends(backend_request: VideoBackendRequest) -> Vec<VideoBackendRequest> {
    let resolved = resolve_video_backend_request(backend_request);
    let explicitly_forced = backend_is_explicitly_forced(backend_request);

    if explicitly_forced {
        return vec![resolved];
    }

    let mut candidates = Vec::new();
    if video_backend_is_enabled(VideoBackendRequest::ForceFfmpeg) {
        candidates.push(VideoBackendRequest::ForceFfmpeg);
    }
    if video_backend_is_enabled(VideoBackendRequest::ForceMpv) {
        candidates.push(VideoBackendRequest::ForceMpv);
    }
    if video_backend_is_enabled(VideoBackendRequest::ForceAppsink) {
        candidates.push(VideoBackendRequest::ForceAppsink);
    }
    if candidates.is_empty() {
        candidates.push(resolved);
    }
    candidates
}
