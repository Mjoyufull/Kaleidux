//! Offline, bounded media profiling. This is never called from the render loop.

use super::{FileCache, taste::MediaProfile};
use anyhow::{Context, Result};
use std::{
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicBool, Ordering},
    time::{Duration, UNIX_EPOCH},
};

pub(crate) fn run(
    cache: &FileCache,
    paths: Vec<PathBuf>,
    palette_seconds: Option<u8>,
    depth_tool: Option<PathBuf>,
    shutdown: &AtomicBool,
) {
    let mut completed = 0;
    let mut failed = 0;
    let mut pending = Vec::with_capacity(32);
    let mut missing_palettes = 0;
    for path in paths {
        if shutdown.load(Ordering::Relaxed) {
            break;
        }
        match profile_one(cache, &path, palette_seconds, shutdown) {
            Ok(profile) => {
                completed += 1;
                if let Some(profile) = profile {
                    missing_palettes +=
                        usize::from(palette_seconds.is_some() && profile.palette.is_none());
                    pending.push((path.clone(), profile));
                    if pending.len() >= 32 {
                        if let Err(error) = cache.store_media_profiles(std::mem::take(&mut pending))
                        {
                            tracing::warn!("[PREGAME] profile batch write failed: {error:#}");
                            return;
                        }
                    }
                }
            }
            Err(error) => {
                failed += 1;
                tracing::debug!("Wallpaper profiling failed: {error:#}");
                continue;
            }
        }
        if let Some(tool) = &depth_tool
            && crate::queue::SmartQueue::get_content_type(&path)
                == Some(crate::queue::ContentType::Image)
            && !path.with_extension("depth.png").exists()
        {
            let depth = path.with_extension("depth.png");
            let temporary = path.with_extension(format!("tmp-{}.depth.png", rand::random::<u64>()));
            let result = crate::bounded_process::capture(
                Command::new(tool).arg(&path).arg(&temporary),
                || shutdown.load(Ordering::Relaxed),
                Duration::from_secs(180),
            )
            .and_then(|_| {
                image::ImageReader::open(&temporary)?
                    .with_guessed_format()?
                    .into_dimensions()?;
                // A competing generator may have completed first.
                if !depth.exists() {
                    std::fs::hard_link(&temporary, &depth)?;
                }
                Ok(())
            });
            let _ = std::fs::remove_file(&temporary);
            if let Err(error) = result {
                tracing::warn!("Depth generator failed: {error:#}");
            }
        }
    }
    if let Err(error) = cache.store_media_profiles(pending) {
        tracing::warn!("[PREGAME] final profile batch write failed: {error:#}");
        return;
    }
    tracing::info!(
        "[PREGAME] profile complete: {completed} succeeded or cached, {failed} failed, {missing_palettes} without requested palettes"
    );
}

fn profile_one(
    cache: &FileCache,
    path: &Path,
    palette_seconds: Option<u8>,
    shutdown: &AtomicBool,
) -> Result<Option<MediaProfile>> {
    let metadata = path.metadata()?;
    anyhow::ensure!(metadata.is_file(), "Not local media");
    let timestamp = metadata.modified()?.duration_since(UNIX_EPOCH)?;
    let modified = timestamp.as_secs();
    let modified_nanos = timestamp.subsec_nanos();
    let size = metadata.len();
    if cache
        .taste
        .read()
        .records
        .get(path)
        .and_then(|record| record.media.as_ref())
        .is_some_and(|media| {
            media.modified == modified
                && media.modified_nanos == modified_nanos
                && media.size == size
                && palette_seconds.is_none_or(|seconds| {
                    media.palette.is_some() && media.palette_seconds == Some(seconds)
                })
        })
    {
        return Ok(None);
    }
    let image =
        crate::queue::SmartQueue::get_content_type(path) == Some(crate::queue::ContentType::Image);
    let (width, height, bitrate) = if image {
        let (width, height) = image::ImageReader::open(path)?
            .with_guessed_format()?
            .into_dimensions()?;
        (width, height, 0)
    } else {
        probe_video(path, shutdown)?
    };
    let palette =
        palette_seconds.and_then(
            |seconds| match sample_palette(path, image, seconds, shutdown) {
                Ok(palette) => Some(palette),
                Err(error) => {
                    tracing::debug!("Palette sampling failed: {error:#}");
                    None
                }
            },
        );
    let current = path.metadata()?;
    anyhow::ensure!(
        current.len() == size && current.modified()? == metadata.modified()?,
        "Media changed during profiling"
    );
    Ok(Some(MediaProfile {
        width,
        height,
        bitrate,
        palette,
        size,
        modified,
        modified_nanos,
        palette_seconds,
    }))
}

fn probe_video(path: &Path, shutdown: &AtomicBool) -> Result<(u32, u32, u64)> {
    let output = crate::bounded_process::capture(
        Command::new("ffprobe")
            .args([
                "-v",
                "error",
                "-select_streams",
                "V:0",
                "-show_entries",
                "stream=width,height,bit_rate:format=bit_rate",
                "-of",
                "json",
                "-protocol_whitelist",
                "file,crypto,data",
                "-i",
            ])
            .arg(path),
        || shutdown.load(Ordering::Relaxed),
        Duration::from_secs(20),
    )?;
    let value: serde_json::Value = serde_json::from_slice(&output)?;
    let stream = value["streams"].get(0).context("No video stream")?;
    let width = stream["width"].as_u64().context("No width")?.try_into()?;
    let height = stream["height"].as_u64().context("No height")?.try_into()?;
    let bitrate = stream["bit_rate"]
        .as_str()
        .and_then(|value| value.parse().ok())
        .or_else(|| value["format"]["bit_rate"].as_str()?.parse().ok())
        .unwrap_or(0);
    Ok((width, height, bitrate))
}

fn sample_palette(path: &Path, image: bool, seconds: u8, shutdown: &AtomicBool) -> Result<[u8; 3]> {
    let mut command = Command::new("ffmpeg");
    command
        .args([
            "-nostdin",
            "-v",
            "error",
            "-threads",
            "1",
            "-protocol_whitelist",
            "file,crypto,data",
            "-i",
        ])
        .arg(path)
        .args(["-map", "0:V:0", "-an", "-sn", "-dn", "-filter_threads", "1"]);
    if image {
        command.args(["-vf", "scale=16:16:flags=area", "-frames:v", "1"]);
    } else {
        command.args([
            "-t",
            &seconds.to_string(),
            "-vf",
            "fps=1,scale=16:16:flags=area",
            "-frames:v",
            &seconds.to_string(),
        ]);
    }
    let output = crate::bounded_process::capture(
        command.args([
            "-c:v", "rawvideo", "-threads", "1", "-pix_fmt", "rgb24", "-f", "rawvideo", "pipe:1",
        ]),
        || shutdown.load(Ordering::Relaxed),
        Duration::from_secs(90),
    )?;
    anyhow::ensure!(!output.is_empty(), "ffmpeg palette sample failed");
    Ok(perceptual_palette(&output))
}

// Average in Oklab, storing lightness, circular hue and chroma in three bytes.
fn perceptual_palette(bytes: &[u8]) -> [u8; 3] {
    let mut sum = [0.0f64; 3];
    let mut count = 0.0f64;
    for rgb in bytes.as_chunks::<3>().0 {
        let [r, g, b] = rgb.map(|value| {
            let v = f64::from(value) / 255.0;
            if v <= 0.04045 {
                v / 12.92
            } else {
                ((v + 0.055) / 1.055).powf(2.4)
            }
        });
        let l = (0.4122214708 * r + 0.5363325363 * g + 0.0514459929 * b).cbrt();
        let m = (0.2119034982 * r + 0.6806995451 * g + 0.1073969566 * b).cbrt();
        let s = (0.0883024619 * r + 0.2817188376 * g + 0.6299787005 * b).cbrt();
        sum[0] += 0.2104542553 * l + 0.7936177850 * m - 0.0040720468 * s;
        sum[1] += 1.9779984951 * l - 2.4285922050 * m + 0.4505937099 * s;
        sum[2] += 0.0259040371 * l + 0.7827717662 * m - 0.8086757660 * s;
        count += 1.0;
    }
    let [l, a, b] = sum.map(|value| value / count.max(1.0));
    let hue = (b.atan2(a) / std::f64::consts::TAU).rem_euclid(1.0);
    [
        (l.clamp(0.0, 1.0) * 255.0).round() as u8,
        (hue * 255.0).round() as u8,
        (a.hypot(b).clamp(0.0, 0.4) / 0.4 * 255.0).round() as u8,
    ]
}
