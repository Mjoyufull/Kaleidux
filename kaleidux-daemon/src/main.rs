use chrono::Local;
use clap::{Parser, ValueEnum};
#[cfg(feature = "backend-appsink")]
use std::time::Instant;
use tracing::{error, info, warn};
use tracing_subscriber::filter::LevelFilter;
use tracing_subscriber::fmt as subscriber_fmt;
use tracing_subscriber::{EnvFilter, Registry, prelude::*};

// Jemalloc is opt-in; production defaults use the system allocator because
// the measured cold-start/RSS trade-off favored it on the reference system.
#[cfg(feature = "jemalloc")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

struct CustomTimer;

impl tracing_subscriber::fmt::time::FormatTime for CustomTimer {
    fn format_time(&self, w: &mut tracing_subscriber::fmt::format::Writer<'_>) -> std::fmt::Result {
        let now = Local::now();
        write!(w, "{}", now.format("%Y-%m-%d %H:%M:%S%.3f"))
    }
}

#[derive(Parser, Debug)]
#[command(author, about, long_about = None)]
struct Args {
    /// Experimental file-backed image decoding with smaller caches and media read-ahead.
    #[arg(long)]
    streamed: bool,
    /// Diagnostic verbosity from 1 (warnings) through 5 (trace-all).
    #[arg(long, value_parser = clap::value_parser!(u8).range(1..=5))]
    log: Option<u8>,
    /// Include identifying paths, URLs and output names in diagnostic logs.
    #[arg(long)]
    log_sensitive: bool,
    /// Force video memory/decode mode: auto, cpu, cuda, dmabuf, nv12, or rgba.
    #[arg(long)]
    video_mode: Option<String>,
    /// Select backend: auto (FFmpeg, then mpv, then appsink), mpv, appsink, or ffmpeg.
    #[arg(long)]
    video_backend: Option<String>,
    /// Select a display backend explicitly when both displays are available.
    #[arg(long, value_enum, default_value_t = DisplayBackend::Auto)]
    display_backend: DisplayBackend,
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum DisplayBackend {
    Auto,
    Wayland,
    X11,
}

fn main() -> anyhow::Result<()> {
    configure_image_allocator();
    // Process-global libva environment sanitization must happen before the
    // Tokio runtime creates worker threads.
    kaleidux_daemon::video::sanitize_libva_driver_env_for_gstreamer();
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .worker_threads(1)
        .max_blocking_threads(16)
        .thread_name("kaleidux-main")
        .build()?;
    let result = runtime.block_on(async_main()).map_err(|error| {
        if kaleidux_daemon::observability::privacy::sensitive() {
            error
        } else {
            anyhow::anyhow!(kaleidux_daemon::observability::privacy::redact(&format!(
                "{error:#}"
            )))
        }
    });
    runtime.shutdown_timeout(std::time::Duration::from_secs(1));
    result
}

fn configure_image_allocator() {
    #[cfg(all(target_os = "linux", target_env = "gnu", not(feature = "jemalloc")))]
    {
        // Keep large, short-lived decode buffers mmap-backed. glibc's adaptive
        // threshold otherwise retains hundreds of MiB after image switching.
        // Respect explicit allocator tuning supplied by the launcher.
        if std::env::var_os("MALLOC_MMAP_THRESHOLD_").is_none()
            && std::env::var_os("MALLOC_TRIM_THRESHOLD_").is_none()
            && std::env::var_os("GLIBC_TUNABLES").is_none()
        {
            // SAFETY: called before worker creation; mallopt accepts integer
            // allocator settings and does not borrow application memory.
            unsafe {
                libc::mallopt(libc::M_MMAP_THRESHOLD, 128 * 1024);
                libc::mallopt(libc::M_TRIM_THRESHOLD, 128 * 1024);
            }
        }
    }
}

async fn async_main() -> anyhow::Result<()> {
    let args = Args::parse();
    kaleidux_daemon::media_policy::initialize(args.streamed)?;
    let log_level = args.log;
    kaleidux_daemon::observability::trace_all::set_trace_all_enabled(log_level == Some(5));
    kaleidux_daemon::observability::privacy::set_sensitive(args.log_sensitive);
    let _guards = init_logging(log_level, args.log_sensitive)?;
    info!("[MEDIA-POLICY] streamed={}", args.streamed);

    if log_level == Some(5) {
        info!(
            "[TRACE5] trace-all diagnostics enabled; expect very high log volume and CPU overhead"
        );
    }

    if let Err(e) = kaleidux_daemon::shaders::ShaderManager::load_cache() {
        tracing::debug!("[SHADER] Could not load WGSL cache: {}", e);
    }

    apply_video_mode(args.video_mode.as_deref());
    apply_video_backend(args.video_backend.as_deref());
    kaleidux_daemon::video::validate_video_mode_backend(
        kaleidux_daemon::video::get_video_mode(),
        kaleidux_daemon::video::resolve_video_backend_request(
            kaleidux_daemon::video::get_video_backend_request(),
        ),
    )?;
    let config = load_config().await?;
    let gstreamer_duration = init_gstreamer()?;

    if selected_display_is_x11(args.display_backend)? {
        info!("Starting X11 Backend...");
        #[cfg(feature = "display-x11")]
        {
            kaleidux_daemon::x11_loop::run(config, log_level, gstreamer_duration).await
        }
        #[cfg(not(feature = "display-x11"))]
        unreachable!("display selection rejects a disabled X11 backend");
    } else {
        info!("Starting Wayland Backend...");
        kaleidux_daemon::wayland_loop::run(config, log_level, gstreamer_duration).await
    }
}

fn init_logging(
    log_level: Option<u8>,
    sensitive: bool,
) -> anyhow::Result<(
    Option<tracing_appender::non_blocking::WorkerGuard>,
    Option<tracing_appender::non_blocking::WorkerGuard>,
)> {
    let filter = match log_level {
        Some(1) => LevelFilter::WARN,
        Some(2) => LevelFilter::INFO,
        Some(3) => LevelFilter::DEBUG,
        Some(4 | 5) => LevelFilter::TRACE,
        None => LevelFilter::WARN,
        Some(_) => LevelFilter::INFO,
    };

    let env_filter = EnvFilter::builder()
        .with_default_directive(filter.into())
        .from_env_lossy()
        .add_directive("wgpu_core=warn".parse().expect("valid wgpu_core filter"))
        .add_directive("wgpu_hal=warn".parse().expect("valid wgpu_hal filter"))
        .add_directive("naga=warn".parse().expect("valid naga filter"))
        .add_directive("calloop=warn".parse().expect("valid calloop filter"))
        .add_directive("tokio=warn".parse().expect("valid tokio filter"))
        .add_directive("polling=warn".parse().expect("valid polling filter"))
        .add_directive("notify=warn".parse().expect("valid notify filter"))
        .add_directive("mio=warn".parse().expect("valid mio filter"))
        .add_directive(
            "smithay_client_toolkit=warn"
                .parse()
                .expect("valid smithay_client_toolkit filter"),
        );

    if let Some(level) = log_level {
        init_file_logging(level, env_filter, sensitive)
    } else {
        let stderr_layer = subscriber_fmt::layer()
            .fmt_fields(kaleidux_daemon::observability::privacy::PrivateFields::new(
                sensitive,
            ))
            .with_writer(std::io::stderr)
            .with_timer(CustomTimer);
        Registry::default()
            .with(env_filter)
            .with(stderr_layer)
            .init();
        Ok((None, None))
    }
}

fn init_file_logging(
    level: u8,
    env_filter: EnvFilter,
    sensitive: bool,
) -> anyhow::Result<(
    Option<tracing_appender::non_blocking::WorkerGuard>,
    Option<tracing_appender::non_blocking::WorkerGuard>,
)> {
    let config_dir = dirs::config_dir()
        .ok_or_else(|| anyhow::anyhow!("Could not find config directory"))?
        .join("kaleidux")
        .join("logs");
    std::fs::create_dir_all(&config_dir)?;

    let timestamp = Local::now().format("%Y-%m-%d_%H-%M-%S%.3f");
    // Fast supervised restart loops can launch more than once per second.
    // Never truncate a prior diagnostic capture if a name collision occurs.
    let (log_path, file) = (0_u8..=99)
        .find_map(|suffix| {
            let suffix = (suffix != 0).then(|| format!("-{suffix}"));
            let log_path = config_dir.join(format!(
                "kaleidux-daemon-{}-{}{}.log",
                timestamp,
                std::process::id(),
                suffix.as_deref().unwrap_or_default()
            ));
            match std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&log_path)
            {
                Ok(file) => Some(Ok((log_path, file))),
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => None,
                Err(error) => Some(Err(error)),
            }
        })
        .transpose()?
        .ok_or_else(|| anyhow::anyhow!("could not allocate a unique daemon log filename"))?;
    if sensitive {
        println!("Logging to file: {}", log_path.display());
    } else {
        println!("Logging enabled; identifying fields are redacted");
    }
    let (non_blocking_file, file_guard) = tracing_appender::non_blocking(file);

    let file_layer = subscriber_fmt::layer()
        .fmt_fields(kaleidux_daemon::observability::privacy::PrivateFields::new(
            sensitive,
        ))
        .with_writer(non_blocking_file)
        .with_ansi(false)
        .with_timer(CustomTimer);
    let (non_blocking_stdout, stdout_guard) = tracing_appender::non_blocking(std::io::stdout());
    let stdout_layer = subscriber_fmt::layer()
        .fmt_fields(kaleidux_daemon::observability::privacy::PrivateFields::new(
            sensitive,
        ))
        .with_writer(non_blocking_stdout)
        .with_timer(CustomTimer);

    Registry::default()
        .with(env_filter)
        .with(stdout_layer)
        .with(file_layer)
        .init();

    info!(
        "Kaleidux Daemon starting... (Level {}, File: {})",
        level,
        config_dir.display()
    );
    Ok((Some(file_guard), Some(stdout_guard)))
}

fn apply_video_mode(video_mode: Option<&str>) {
    let Some(mode_str) = video_mode else {
        return;
    };

    let deprecated_cuda_alias = mode_str.eq_ignore_ascii_case("cuda-strict");
    let deprecated_dmabuf_alias = mode_str.eq_ignore_ascii_case("zero-copy");
    let mode = match mode_str.to_lowercase().as_str() {
        "cuda" | "nvdec" | "nvidia" | "cuda-strict" => {
            kaleidux_daemon::video::VideoMode::StrictCuda
        }
        "cpu" => kaleidux_daemon::video::VideoMode::ForceCpu,
        "dmabuf" | "dma-buf" | "zero-copy" => kaleidux_daemon::video::VideoMode::ForceDmaBuf,
        "nv12" => kaleidux_daemon::video::VideoMode::ForceNv12,
        "rgba" => kaleidux_daemon::video::VideoMode::ForceRgba,
        "auto" => kaleidux_daemon::video::VideoMode::Auto,
        other => {
            let msg = format!(
                "ERROR: Unknown --video-mode '{}', valid: auto, cpu, cuda, cuda-strict, dmabuf, nv12, rgba",
                other
            );
            eprintln!("{}", msg);
            error!("{}", msg);
            std::process::exit(1);
        }
    };

    if deprecated_cuda_alias {
        warn!(
            "[VIDEO] --video-mode cuda-strict is deprecated; use --video-mode cuda for strict CUDA-only negotiation"
        );
    }
    if deprecated_dmabuf_alias {
        warn!(
            "[VIDEO] --video-mode zero-copy is deprecated; use --video-mode dmabuf to force the DMA-BUF path or --video-mode auto to let Kaleidux choose the fastest zero-copy path"
        );
    }
    kaleidux_daemon::video::set_video_mode(mode);
}

fn apply_video_backend(video_backend: Option<&str>) {
    let Some(backend_str) = video_backend else {
        if let Ok(value) = std::env::var("KLD_VIDEO_BACKEND") {
            apply_video_backend(Some(value.as_str()));
        }
        return;
    };

    let legacy_mpv_alias = backend_str.eq_ignore_ascii_case("mpv-experimental");
    let legacy_ffmpeg_alias = matches!(
        backend_str.to_lowercase().as_str(),
        "native" | "native-experimental" | "ffmpeg-native"
    );
    let request = match backend_str.to_lowercase().as_str() {
        "auto" => kaleidux_daemon::video::VideoBackendRequest::Auto,
        "appsink" | "gst" | "gstreamer" => {
            kaleidux_daemon::video::VideoBackendRequest::ForceAppsink
        }
        "mpv" | "libmpv" | "mpv-experimental" => {
            kaleidux_daemon::video::VideoBackendRequest::ForceMpv
        }
        "ffmpeg" | "libav" | "native" | "native-experimental" | "ffmpeg-native" => {
            kaleidux_daemon::video::VideoBackendRequest::ForceFfmpeg
        }
        other => {
            let msg = format!(
                "ERROR: Unknown --video-backend '{}', valid: auto, appsink, mpv, ffmpeg",
                other
            );
            eprintln!("{}", msg);
            error!("{}", msg);
            std::process::exit(1);
        }
    };
    if request != kaleidux_daemon::video::VideoBackendRequest::Auto
        && !kaleidux_daemon::video::video_backend_is_enabled(request)
    {
        let msg = format!(
            "ERROR: --video-backend '{}' is disabled in this build; rebuild with --features {} (enabled backends: {:?})",
            backend_str,
            kaleidux_daemon::video::video_backend_feature(request),
            kaleidux_daemon::video::enabled_video_backend_labels(),
        );
        eprintln!("{msg}");
        error!("{msg}");
        std::process::exit(2);
    }
    if legacy_ffmpeg_alias {
        warn!(
            "[VIDEO] --video-backend {} is deprecated; the FFmpeg backend is now selected with --video-backend ffmpeg",
            backend_str
        );
    }
    if legacy_mpv_alias {
        warn!(
            "[VIDEO] --video-backend mpv-experimental is deprecated; use --video-backend mpv to force the compatibility backend"
        );
    }
    kaleidux_daemon::video::set_video_backend_request(request);
}

async fn load_config() -> anyhow::Result<kaleidux_daemon::orchestration::Config> {
    let config = kaleidux_daemon::orchestration::Config::load()
        .await
        .map_err(|error| anyhow::anyhow!("Failed to load configuration: {error:#}"))?;

    Ok(config)
}

fn init_gstreamer() -> anyhow::Result<std::time::Duration> {
    #[cfg(not(feature = "backend-appsink"))]
    {
        info!("GStreamer appsink backend is disabled; skipping initialization.");
        return Ok(std::time::Duration::ZERO);
    }

    #[cfg(feature = "backend-appsink")]
    {
        use kaleidux_daemon::video::VideoBackendRequest;
        if matches!(
            kaleidux_daemon::video::get_video_backend_request(),
            VideoBackendRequest::ForceFfmpeg | VideoBackendRequest::ForceMpv
        ) {
            return Ok(std::time::Duration::ZERO);
        }
        let gstreamer_start = Instant::now();
        gstreamer::init()?;
        if kaleidux_daemon::observability::trace_all::trace_all_enabled() {
            gstreamer::log::set_active(true);
            gstreamer::log::set_default_threshold(gstreamer::DebugLevel::Trace);
            info!("[TRACE5] GStreamer debug threshold set to TRACE");
        }
        kaleidux_daemon::video::configure_hw_decoders();
        kaleidux_daemon::video::validate_selected_video_mode(
            kaleidux_daemon::video::get_video_mode(),
        )?;
        let gstreamer_duration = gstreamer_start.elapsed();
        info!("GStreamer initialized.");
        Ok(gstreamer_duration)
    }
}

fn selected_display_is_x11(backend: DisplayBackend) -> anyhow::Result<bool> {
    let x11_requested = match backend {
        DisplayBackend::Auto => {
            std::env::var_os("WAYLAND_DISPLAY").is_none()
                && std::env::var_os("WAYLAND_SOCKET").is_none()
                && std::env::var_os("DISPLAY").is_some()
        }
        DisplayBackend::Wayland => false,
        DisplayBackend::X11 => true,
    };
    if x11_requested {
        anyhow::ensure!(
            cfg!(feature = "display-x11"),
            "X11 is the active display but this build disabled it; rebuild with --features display-x11 or use the full build"
        );
        return Ok(true);
    }
    anyhow::ensure!(
        cfg!(feature = "display-wayland"),
        "Wayland is the active display but this build disabled it; rebuild with --features display-wayland or use the full build"
    );
    Ok(false)
}
