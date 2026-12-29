#![allow(
    dead_code,
    unused_variables,
    unused_mut,
    unused_imports,
    unused_assignments,
    unused_attributes
)]
use anyhow::Context;
use clap::{Parser, Subcommand};
use kaleidux_common::{MediaPlayerAction, MediaPlayerRequest, Request, Response};
use std::path::PathBuf;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::UnixStream;
mod layers;
mod wallpaper_data;
mod widgets;
use layers::layer_request;

#[derive(Parser)]
#[command(
    name = "kldctl",
    version,
    about = "Kaleidux control utility - manage your dynamic wallpapers",
    long_about = r#"
Kaleidux Control Utility (kldctl)
═════════════════════════════════

A CLI tool to control the Kaleidux wallpaper daemon.

All wallpaper configuration (paths, transitions, volume) is done through
the config file at ~/.config/kaleidux/config.toml

EXAMPLES:
  kldctl next                               Skip to next wallpaper
  kldctl reload                             Reload config from disk
  kldctl love ~/wallpapers/fav.jpg -m 3.0   3x more likely to appear
  kldctl query                              Show connected outputs
  kldctl pause                              Pause video playback

TRANSITIONS (configured in config.toml):
  fade, cube, angular, ripple, doom, pixelize, crosswarp, 
  directional, dreamy, swirl, heart, burn, circle, random, ...
  (50+ transitions available - see documentation)

CONFIG:
  ~/.config/kaleidux/config.toml
"#,
    after_help = "Use 'kldctl <command> --help' for more info on a specific command."
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,

    /// Daemon socket path (defaults to XDG_RUNTIME_DIR/kaleidux.sock or /tmp/kaleidux-{USER}.sock)
    #[arg(short, long, global = true)]
    socket: Option<String>,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a user-provided kldctl-NAME executable from PATH
    Run {
        name: String,
        #[arg(trailing_var_arg = true, allow_hyphen_values = true)]
        args: Vec<std::ffi::OsString>,
    },

    /// Replace this output's shader stack (no arguments clears)
    #[command(name = "shader", alias = "filter")]
    Filter {
        layers: Vec<String>,
        /// Idle animation rate; zero waits for new wallpaper frames
        #[arg(long, default_value_t = 0, value_parser = layers::parse_layer_fps)]
        fps: u16,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Replace this output's ordered wallpaper overlays (no arguments clears)
    Morph {
        layers: Vec<String>,
        /// Update or clear this morph group independently
        #[arg(long)]
        group: Option<String>,
        /// Paint this group below or above other morphs
        #[arg(long, default_value_t = 0, allow_negative_numbers = true)]
        order: i16,
        /// Animate each update in over 0–1000 milliseconds
        #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u16).range(0..=1000))]
        enter_ms: u16,
        /// Render the group on its own Wayland layer-shell surface
        #[arg(long, requires = "group", value_parser = layers::surface_layer)]
        surface: Option<kaleidux_common::MorphSurfaceLayer>,
        /// Reserve space along this screen edge
        #[arg(long, requires = "surface", value_parser = layers::panel_edge)]
        panel: Option<kaleidux_common::MorphPanelEdge>,
        /// Allow the compositor to focus this morph when clicked
        #[arg(long, requires = "surface")]
        keyboard: bool,
        /// Arrange layers in a row, column, or grid:COLUMNS
        #[arg(long, value_parser = layers::layout_columns)]
        layout: Option<usize>,
        /// Output-relative layout bounds: x,y,width,height
        #[arg(long, requires = "layout", value_parser = layers::layout_bounds)]
        bounds: Option<[f32; 4]>,
        /// Output-relative spacing between cells
        #[arg(long, requires = "layout")]
        gap: Option<f32>,
        /// Idle animation rate; zero leaves the overlays static
        #[arg(long, default_value_t = 0, value_parser = layers::parse_layer_fps)]
        fps: u16,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Install or clear a reusable morph recipe
    Widget {
        file: PathBuf,
        /// Override a recipe variable with NAME=VALUE
        #[arg(long = "var")]
        variables: Vec<String>,
        #[arg(long)]
        clear: bool,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Print morph activations as JSON lines
    MorphWatch {
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Print desktop player state changes as JSON lines
    PlayerWatch {
        /// Target a specific MPRIS player by name or full bus name
        #[arg(long)]
        player: Option<String>,
    },
    /// Print changing desktop window state as JSON lines
    WindowWatch,
    /// Read or control the active desktop media player
    Player {
        /// Target a specific MPRIS player by name or full bus name
        #[arg(long, global = true)]
        player: Option<String>,
        #[command(subcommand)]
        action: Option<PlayerSubcommand>,
    },
    /// Use one procedural shader as the wallpaper. No path clears it.
    ShaderWallpaper {
        path: Option<String>,
        #[arg(long, default_value = "unlimited", value_parser = layers::parse_layer_fps)]
        fps: u16,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Send pointer, audio, date and custom values to the active shaders (JSON)
    React {
        values: String,
        /// Apply data and controls to this named morph group
        #[arg(long)]
        group: Option<String>,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Print the configured shader and morph order as JSON
    #[command(alias = "morphs")]
    Layers {
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Show wallpaper and scene timing on one output
    Info {
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Export a PNG of the current wallpaper frame or the start of a scene
    Frame(wallpaper_data::FrameArgs),
    /// Show a candidate while preserving the current wallpaper and queue
    Preview {
        path: std::path::PathBuf,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Restore the original wallpaper, or keep the preview with --apply
    PreviewEnd {
        #[arg(long)]
        apply: bool,
    },
    /// Set a solid wallpaper colour (#RRGGBB or #RRGGBBAA)
    #[command(name = "colour", alias = "color")]
    Colour {
        colour: String,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Jump to a wallpaper inside the slideshow directory
    Jump {
        path: std::path::PathBuf,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Insert an image or video into the queue and display it now
    Set {
        path: std::path::PathBuf,
        #[arg(short, long)]
        output: Option<String>,
        /// Queue a long video as bounded excerpts (seconds per excerpt)
        #[arg(long, num_args = 0..=1, default_missing_value = "180", conflicts_with_all = ["reveal_map", "transition"])]
        sequence: Option<u64>,
        /// PNG with per-pixel transition timing
        #[arg(long, value_name = "PNG", conflicts_with = "transition")]
        reveal_map: Option<std::path::PathBuf>,
        /// Built-in transition name or custom:NAME for this switch
        #[arg(long = "transhader", alias = "transition", value_name = "NAME")]
        transition: Option<String>,
    },
    /// Open a local Wallpaper Engine project, package or installed Workshop item
    Workshop {
        item: String,
        /// Override a declared scene property using NAME=JSON
        #[arg(long = "property")]
        properties: Vec<String>,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Display an image or video from the slideshow or an external path
    Img {
        path: std::path::PathBuf,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Show the system power source and battery charge as JSON
    Power,
    /// Read or update an active HTML wallpaper
    Web {
        /// Property values as JSON
        properties: Option<String>,
        #[arg(long, value_parser = clap::value_parser!(u8).range(0..=100))]
        volume: Option<u8>,
        #[arg(short, long)]
        output: Option<String>,
    },
    /// Show current daemon status and playback state
    #[command(visible_alias = "st")]
    Status,

    /// Switch to the next wallpaper in the queue
    #[command(visible_alias = "n")]
    Next {
        /// Target output (default: main monitor; use all for every output)
        #[arg(short, long)]
        output: Option<String>,
    },

    /// Rotate the current wallpapers across the listed outputs (default: all outputs)
    Switch { outputs: Vec<String> },

    /// Switch to the previous wallpaper (if history exists)
    #[command(visible_alias = "p")]
    Prev {
        /// Target output (default: main monitor; use all for every output)
        #[arg(short, long)]
        output: Option<String>,
    },

    /// Mark a file as "loved" - increases its selection frequency
    ///
    /// Loved files appear more often based on their multiplier.
    /// A multiplier of 2.0 means 2x more likely to be picked.
    Love {
        /// Path to the file (defaults to the current wallpaper)
        path: Option<std::path::PathBuf>,

        /// Output to read the current wallpaper from
        #[arg(short, long)]
        output: Option<String>,

        /// Frequency multiplier (e.g., 2.0 = 2x more likely)
        #[arg(short, long, default_value = "2.0")]
        multiplier: f32,
    },

    /// Remove a file from the love list (reset to normal frequency)
    Unlove {
        /// Path to the file
        path: Option<std::path::PathBuf>,
        #[arg(short, long)]
        output: Option<String>,
    },

    /// Reduce wallpaper frequency, or exclude it from automatic selection
    Dislike {
        path: Option<std::path::PathBuf>,
        #[arg(short, long)]
        output: Option<String>,
        #[arg(long)]
        hard: bool,
    },

    /// Profile the configured library for display matching and optional palette selection
    Pregame {
        #[arg(long)]
        palette: bool,
        #[arg(long, default_value_t = 10, value_parser = clap::value_parser!(u8).range(1..=60))]
        seconds: u8,
        /// Executable accepting an input image and output depth PNG
        #[arg(long)]
        depth_tool: Option<std::path::PathBuf>,
    },

    /// List all loved wallpapers with their multipliers
    #[command(visible_alias = "ll")]
    Lovelist,

    /// Pause video playback and automatic wallpaper rotation
    Pause,

    /// Clear manual pause (named inhibitors still apply)
    Resume,

    /// Enable or disable gaming mode for all outputs
    Gaming {
        #[arg(value_parser = ["on", "off"])]
        state: String,
    },

    /// Inhibit wallpaper playback with a named reason
    Inhibit {
        /// Reason for inhibiting playback
        reason: String,
    },

    /// Uninhibit wallpaper playback for a named reason
    Uninhibit {
        /// Reason to remove
        reason: String,
    },

    /// List active pause inhibitors
    Inhibitors {
        #[command(subcommand)]
        command: Option<InhibitorSubcommand>,
    },

    /// Stop the current wallpaper
    Stop,

    /// Query connected outputs and their current wallpaper
    #[command(visible_alias = "q")]
    Query,

    /// Validate configuration file without starting daemon
    #[command(name = "check-config", visible_alias = "cc")]
    CheckConfig,

    /// Reload configuration from disk
    Reload,

    /// Stop the daemon gracefully
    Kill,

    /// Clear wallpaper on output(s) - show black screen
    Clear {
        /// Target output (default: main monitor; use all for every output)
        #[arg(short, long)]
        output: Option<String>,
    },

    /// Manage playlists
    Playlist {
        #[command(subcommand)]
        command: PlaylistSubcommand,
    },

    /// Manage blacklist
    Blacklist {
        #[command(subcommand)]
        command: BlacklistSubcommand,
    },

    /// Dump current performance counters from the daemon
    #[command(name = "perf-snapshot")]
    PerfSnapshot,

    /// Show recently played wallpapers
    History {
        /// Target output (default: main monitor; use all for every output)
        #[arg(short, long)]
        output: Option<String>,
    },
}

#[derive(Subcommand)]
enum PlayerSubcommand {
    /// Show playback and track details as JSON (the default)
    Status,
    /// List MPRIS players that are currently available
    List,
    /// Prefer one player, or select automatically when omitted
    Focus {
        name: Option<String>,
    },
    Play,
    Pause,
    PlayPause,
    Stop,
    Next,
    Previous,
    /// Turn shuffle on or off
    Shuffle {
        mode: Toggle,
    },
    /// Repeat the current track, the playlist, or switch repeat off
    Repeat {
        mode: PlayerRepeat,
    },
    /// Seek to a position in the current track
    SeekTo {
        seconds: u64,
    },
    /// Seek relative to the current playback position
    Seek {
        #[arg(allow_negative_numbers = true)]
        seconds: i64,
    },
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Toggle {
    Off,
    On,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum PlayerRepeat {
    Off,
    Track,
    Playlist,
}

#[derive(Subcommand)]
enum PlaylistSubcommand {
    /// Create a new playlist
    Create { name: String },
    /// Delete a playlist
    Delete { name: String },
    /// Add a file to a playlist
    Add { name: String, path: String },
    /// Remove a file from a playlist
    Remove { name: String, path: String },
    /// Load/Activate a playlist (omit name to reset/unload)
    Load { name: Option<String> },
    /// List all playlists
    List,
}

#[derive(Subcommand)]
enum BlacklistSubcommand {
    /// Add a file to the blacklist
    Add { path: String },
    /// Remove a file from the blacklist
    Remove { path: String },
    /// List blacklisted files
    List,
}

#[derive(Subcommand)]
enum InhibitorSubcommand {
    /// List active pause inhibitors
    List,
}

#[tokio::main]
async fn main() -> std::process::ExitCode {
    match run().await {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("Error: {error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

async fn run() -> anyhow::Result<()> {
    let mut args: Vec<_> = std::env::args_os().collect();
    if let Some(index) = args.iter().position(|arg| arg == "-Syy" || arg == "-Sdyy") {
        if args[index] == "-Sdyy" {
            args.insert(index + 1, "--palette".into());
        }
        args[index] = "pregame".into();
    }
    let cli = Cli::parse_from(args);

    let socket_path = cli
        .socket
        .or_else(|| {
            std::env::var("KLD_SOCKET")
                .ok()
                .filter(|path| !path.is_empty())
        })
        .unwrap_or_else(|| {
            dirs::runtime_dir()
                .map(|dir| dir.join("kaleidux.sock").to_string_lossy().into_owned())
                .unwrap_or_else(|| {
                    let user = std::env::var("USER").unwrap_or_else(|_| "kaleidux".to_owned());
                    format!("/tmp/kaleidux-{user}.sock")
                })
        });
    if let Commands::Run { name, args } = &cli.command {
        use std::os::unix::process::CommandExt;

        anyhow::ensure!(
            !name.is_empty()
                && name.len() <= 64
                && name
                    .bytes()
                    .all(|byte| byte.is_ascii_alphanumeric() || b"-_".contains(&byte)),
            "Extension name must contain only ASCII letters, digits, hyphens or underscores"
        );
        let executable = format!("kldctl-{name}");
        return Err(std::process::Command::new(&executable)
            .args(args)
            .env("KLD_SOCKET", &socket_path)
            .exec())
        .with_context(|| format!("Cannot run {executable}"));
    }

    // Handle local commands first (don't need daemon connection)
    if let Commands::CheckConfig = &cli.command {
        // Validate configuration without connecting to daemon
        let config_path = dirs::config_dir()
            .map(|p| p.join("kaleidux").join("config.toml"))
            .unwrap_or_else(|| std::path::PathBuf::from("config.toml"));

        if !config_path.exists() {
            println!(
                "✓ No config file found at {:?} (using defaults)",
                config_path
            );
            return Ok(());
        }

        let content = std::fs::read_to_string(&config_path)?;
        match toml::from_str::<toml::Value>(&content) {
            Ok(_) => println!("✓ Configuration valid: {:?}", config_path),
            Err(e) => {
                eprintln!("✗ Configuration error: {}", e);
                std::process::exit(1);
            }
        }
        return Ok(());
    }

    let frame_file = match &cli.command {
        Commands::Frame(args) => Some(args.file.clone()),
        _ => None,
    };
    let request = match cli.command {
        Commands::Filter {
            layers,
            fps,
            output,
        } => layer_request(kaleidux_common::LayerStage::Filter, layers, fps, output)?,
        Commands::Morph {
            layers,
            fps,
            output,
            group,
            order,
            enter_ms,
            surface,
            panel,
            keyboard,
            layout,
            bounds,
            gap,
        } => {
            let mut request =
                layer_request(kaleidux_common::LayerStage::Morph, layers, fps, output)?;
            if let Request::LayersSet(selection) = &mut request {
                selection.group = group;
                selection.presentation = kaleidux_common::MorphPresentation {
                    order,
                    enter_ms,
                    surface: surface.map(|layer| kaleidux_common::MorphSurface {
                        layer,
                        panel,
                        keyboard,
                    }),
                };
                selection.layout = layout.map(|columns| kaleidux_common::MorphLayout {
                    columns,
                    bounds: bounds.unwrap_or([0.04, 0.04, 0.92, 0.2]),
                    gap: gap.unwrap_or(0.01),
                });
            }
            request
        }
        Commands::ShaderWallpaper { path, fps, output } => layers::layer_request(
            kaleidux_common::LayerStage::Wallpaper,
            path.into_iter().collect(),
            fps,
            output,
        )?,
        Commands::React {
            values,
            output,
            group,
        } => {
            let mut inputs: kaleidux_common::LayerInputs = serde_json::from_str(&values)?;
            if output.is_some() {
                inputs.output = output;
            }
            if group.is_some() {
                inputs.group = group;
            }
            Request::LayerInputs(inputs)
        }
        Commands::Widget {
            file,
            variables,
            clear,
            output,
        } => widgets::request(&file, variables, clear, output)?,
        Commands::Layers { output } => Request::LayersQuery { output },
        Commands::Info { output } => Request::WallpaperInfo { output },
        Commands::Frame(args) => Request::Frame(args.request()?),
        Commands::Preview { path, output } => Request::Preview {
            path: media_locator(path)?,
            output,
        },
        Commands::PreviewEnd { apply } => Request::PreviewEnd { apply },
        Commands::Colour { colour, output } => Request::Set {
            path: format!("colour:{colour}"),
            output,
        },
        Commands::Status => Request::QueryOutputs,
        Commands::Next { output } => Request::Next { output },
        Commands::Switch { outputs } => Request::Switch { outputs },
        Commands::Jump { path, output } => Request::Jump {
            path: media_locator(path)?,
            output,
        },
        Commands::Set {
            path,
            output,
            reveal_map,
            transition,
            sequence,
        } => {
            let path = media_locator(path)?;
            if let Some(seconds) = sequence {
                Request::SetSequence {
                    path,
                    output,
                    seconds,
                }
            } else if let Some(map) = reveal_map {
                Request::SetReveal {
                    path,
                    output,
                    map: map.canonicalize()?.to_string_lossy().into_owned(),
                }
            } else if let Some(transition) = transition {
                Request::SetTransition {
                    path,
                    output,
                    transition,
                }
            } else {
                Request::Set { path, output }
            }
        }
        Commands::Workshop {
            item,
            output,
            properties,
        } => {
            let item = if item.bytes().all(|byte| byte.is_ascii_digit()) {
                item
            } else {
                media_locator(item.into())?
            };
            let properties = properties
                .iter()
                .map(|assignment| {
                    let (name, value) = assignment
                        .split_once('=')
                        .ok_or_else(|| anyhow::anyhow!("Use --property NAME=JSON"))?;
                    anyhow::ensure!(!name.is_empty(), "Workshop property name is empty");
                    let value = serde_json::from_str(value)
                        .unwrap_or_else(|_| serde_json::Value::String(value.into()));
                    Ok((name.to_owned(), value))
                })
                .collect::<anyhow::Result<serde_json::Map<_, _>>>()?;
            Request::Workshop {
                item,
                output,
                properties,
            }
        }
        Commands::Img { path, output } => Request::Img {
            path: media_locator(path)?,
            output,
        },
        Commands::Prev { output } => Request::Prev { output },
        Commands::Love {
            path,
            output,
            multiplier,
        } => Request::Rate {
            path: path.map(rating_locator).transpose()?,
            output,
            multiplier,
        },
        Commands::Unlove { path, output } => Request::Rate {
            path: path.map(rating_locator).transpose()?,
            output,
            multiplier: 1.0,
        },
        Commands::Dislike { path, output, hard } => Request::Rate {
            path: path.map(rating_locator).transpose()?,
            output,
            multiplier: if hard { 0.0 } else { 0.25 },
        },
        Commands::Pregame {
            palette,
            seconds,
            depth_tool,
        } => Request::Pregame {
            palette_seconds: palette.then_some(seconds),
            depth_tool: depth_tool
                .or_else(|| std::env::var_os("KLD_DEPTH_TOOL").map(Into::into))
                .map(|path| path.to_string_lossy().into_owned()),
        },
        Commands::Lovelist => Request::LoveitList,
        Commands::Pause => Request::Pause,
        Commands::Resume => Request::Resume,
        Commands::Gaming { state } => {
            if state == "on" {
                Request::Inhibit {
                    reason: "gaming".into(),
                }
            } else {
                Request::Uninhibit {
                    reason: "gaming".into(),
                }
            }
        }
        Commands::Inhibit { reason } => Request::Inhibit { reason },
        Commands::Uninhibit { reason } => Request::Uninhibit { reason },
        Commands::Inhibitors { .. } => Request::Inhibitors,
        Commands::Power => Request::Power,
        Commands::Web {
            properties,
            volume,
            output,
        } => Request::Web(kaleidux_common::WebRequest {
            properties: properties
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
            output,
            volume,
        }),
        Commands::Stop => Request::Stop,
        Commands::Query => Request::QueryOutputs,
        Commands::Reload => Request::Reload,
        Commands::Kill => Request::Kill,
        Commands::Clear { output } => Request::Clear { output },

        Commands::CheckConfig => unreachable!(),
        Commands::Playlist { command } => Request::Playlist(match command {
            PlaylistSubcommand::Create { name } => {
                kaleidux_common::PlaylistCommand::Create { name }
            }
            PlaylistSubcommand::Delete { name } => {
                kaleidux_common::PlaylistCommand::Delete { name }
            }
            PlaylistSubcommand::Add { name, path } => {
                kaleidux_common::PlaylistCommand::Add { name, path }
            }
            PlaylistSubcommand::Remove { name, path } => {
                kaleidux_common::PlaylistCommand::Remove { name, path }
            }
            PlaylistSubcommand::Load { name } => kaleidux_common::PlaylistCommand::Load { name },
            PlaylistSubcommand::List => kaleidux_common::PlaylistCommand::List,
        }),
        Commands::Blacklist { command } => Request::Blacklist(match command {
            BlacklistSubcommand::Add { path } => kaleidux_common::BlacklistCommand::Add { path },
            BlacklistSubcommand::Remove { path } => {
                kaleidux_common::BlacklistCommand::Remove { path }
            }
            BlacklistSubcommand::List => kaleidux_common::BlacklistCommand::List,
        }),
        Commands::History { output } => Request::History { output },
        Commands::MorphWatch { output } => Request::MorphWatch { output },
        Commands::PlayerWatch { player } => Request::MediaPlayerWatch { player },
        Commands::WindowWatch => Request::WindowWatch,
        Commands::Player { player, action } => Request::MediaPlayer(MediaPlayerRequest {
            player,
            action: match action.unwrap_or(PlayerSubcommand::Status) {
                PlayerSubcommand::Status => MediaPlayerAction::Status,
                PlayerSubcommand::List => MediaPlayerAction::List,
                PlayerSubcommand::Focus { name } => MediaPlayerAction::Focus { name },
                PlayerSubcommand::Play => MediaPlayerAction::Play,
                PlayerSubcommand::Pause => MediaPlayerAction::Pause,
                PlayerSubcommand::PlayPause => MediaPlayerAction::PlayPause,
                PlayerSubcommand::Stop => MediaPlayerAction::Stop,
                PlayerSubcommand::Next => MediaPlayerAction::Next,
                PlayerSubcommand::Previous => MediaPlayerAction::Previous,
                PlayerSubcommand::Shuffle { mode } => MediaPlayerAction::Shuffle {
                    enabled: matches!(mode, Toggle::On),
                },
                PlayerSubcommand::Repeat { mode } => MediaPlayerAction::Repeat {
                    mode: match mode {
                        PlayerRepeat::Off => kaleidux_common::RepeatMode::Off,
                        PlayerRepeat::Track => kaleidux_common::RepeatMode::Track,
                        PlayerRepeat::Playlist => kaleidux_common::RepeatMode::Playlist,
                    },
                },
                PlayerSubcommand::SeekTo { seconds } => MediaPlayerAction::SeekTo {
                    position_us: i64::try_from(seconds)?
                        .checked_mul(1_000_000)
                        .ok_or_else(|| anyhow::anyhow!("Seek position is out of range"))?,
                    track_id: None,
                },
                PlayerSubcommand::Seek { seconds } => MediaPlayerAction::Seek {
                    offset_us: seconds
                        .checked_mul(1_000_000)
                        .ok_or_else(|| anyhow::anyhow!("Seek offset is out of range"))?,
                },
            },
        }),
        Commands::Run { .. } => unreachable!("local extension dispatch"),
        Commands::PerfSnapshot => Request::PerfSnapshot,
    };

    // Connect to daemon
    match UnixStream::connect(&socket_path).await {
        Ok(mut stream) => {
            let req_json = serde_json::to_string(&request)?;
            stream.write_all(req_json.as_bytes()).await?;
            stream.write_all(b"\n").await?;
            if matches!(
                request,
                Request::MorphWatch { .. }
                    | Request::MediaPlayerWatch { .. }
                    | Request::WindowWatch
            ) {
                return layers::watch_events(stream).await;
            }
            if let Some(file) = frame_file {
                return wallpaper_data::read_png(stream, file).await;
            }

            // Read response
            let mut response = String::new();
            stream.read_to_string(&mut response).await?;

            if !response.is_empty() {
                // Try to parse as Response to pretty print if it's a list
                if let Ok(resp) = serde_json::from_str::<Response>(&response) {
                    match resp {
                        Response::WallpaperInfo(info) => {
                            println!("{}", serde_json::to_string_pretty(&info)?);
                        }
                        Response::Web(state) => {
                            println!("{}", serde_json::to_string_pretty(&state)?)
                        }
                        Response::Power(status) => {
                            println!("{}", serde_json::to_string_pretty(&status)?)
                        }
                        Response::MediaPlayer(status) => {
                            println!("{}", serde_json::to_string_pretty(&status)?);
                        }
                        Response::MediaPlayers(names) => {
                            println!("{}", serde_json::to_string_pretty(&names)?);
                        }
                        Response::FramePng(_) => anyhow::bail!("Unexpected PNG response"),
                        Response::Layers(layers) => {
                            println!("{}", serde_json::to_string_pretty(&layers)?)
                        }
                        Response::LoveitList(entries) => {
                            println!("{:<50} | {:<12} | {:<6} | Uses", "Path", "Output", "Rating");
                            println!("{}", "-".repeat(66));
                            for entry in entries {
                                println!(
                                    "{:<50} | {:<12} | {:<6.2} | {}",
                                    entry.path,
                                    entry.output.as_deref().unwrap_or("all"),
                                    entry.multiplier,
                                    entry.count
                                );
                            }
                        }
                        Response::OutputInfo(outputs) => {
                            println!(
                                "{:<10} | {:<10} | {:<30}",
                                "Output", "Size", "Current Wallpaper"
                            );
                            println!("{}", "-".repeat(56));
                            for out in outputs {
                                println!(
                                    "{:<10} | {}x{} | {:<30}",
                                    out.name,
                                    out.width,
                                    out.height,
                                    out.current_wallpaper.unwrap_or_else(|| "none".to_string())
                                );
                            }
                        }
                        Response::Error(e) => anyhow::bail!("{e}"),
                        Response::Ok => println!("OK"),
                        Response::Playlists(names) => {
                            println!("Playlists:");
                            for name in names {
                                println!(" - {}", name);
                            }
                        }
                        Response::Blacklist(paths) => {
                            println!("Blacklisted Files:");
                            for path in paths {
                                println!(" - {}", path);
                            }
                        }
                        Response::History(paths) => {
                            println!("History (most recent last):");
                            for (i, path) in paths.iter().enumerate() {
                                println!(" {:>2}. {}", i + 1, path);
                            }
                        }
                        Response::PerfSnapshot(snapshot) => println!("{}", snapshot),
                        Response::Inhibitors(reasons) => {
                            println!("Inhibitors:");
                            for reason in reasons {
                                println!(" - {}", reason);
                            }
                        }
                    }
                } else {
                    println!("{}", response);
                }
            } else {
                println!("OK");
            }
        }
        Err(e) => {
            eprintln!("Failed to connect to daemon at {}: {}", socket_path, e);
            eprintln!("Is kaleidux-daemon running?");
            std::process::exit(1);
        }
    }

    Ok(())
}

fn rating_locator(path: std::path::PathBuf) -> anyhow::Result<String> {
    if let Ok(locator) = media_locator(path.clone()) {
        return Ok(locator);
    }
    let absolute = if path.is_absolute() {
        path
    } else {
        std::env::current_dir()?.join(path)
    };
    Ok(absolute.to_string_lossy().into_owned())
}

fn media_locator(path: std::path::PathBuf) -> anyhow::Result<String> {
    let input = path
        .to_str()
        .ok_or_else(|| anyhow::anyhow!("Media source must be UTF-8"))?;
    if input.contains("://")
        || input.starts_with('#')
        || input.starts_with("colour:")
        || input.starts_with("color:")
        || [
            "youtube.com/",
            "www.youtube.com/",
            "m.youtube.com/",
            "youtu.be/",
        ]
        .iter()
        .any(|prefix| input.starts_with(prefix))
    {
        return Ok(input.to_owned());
    }
    Ok(std::fs::canonicalize(path)?.to_string_lossy().into_owned())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_inhibit_command() {
        let cli = Cli::try_parse_from(["kldctl", "inhibit", "game"]).expect("parse inhibit");
        match cli.command {
            Commands::Inhibit { reason } => assert_eq!(reason, "game"),
            _ => panic!("wrong command parsed"),
        }
    }

    #[test]
    fn parse_uninhibit_command() {
        let cli = Cli::try_parse_from(["kldctl", "uninhibit", "game"]).expect("parse uninhibit");
        match cli.command {
            Commands::Uninhibit { reason } => assert_eq!(reason, "game"),
            _ => panic!("wrong command parsed"),
        }
    }

    #[test]
    fn parse_inhibitors_command_default_and_list() {
        let cli = Cli::try_parse_from(["kldctl", "inhibitors"]).expect("parse inhibitors");
        match cli.command {
            Commands::Inhibitors { command } => assert!(command.is_none()),
            _ => panic!("wrong command parsed"),
        }

        let cli_list =
            Cli::try_parse_from(["kldctl", "inhibitors", "list"]).expect("parse inhibitors list");
        match cli_list.command {
            Commands::Inhibitors { command } => {
                assert!(matches!(command, Some(InhibitorSubcommand::List)))
            }
            _ => panic!("wrong command parsed"),
        }
    }
}
