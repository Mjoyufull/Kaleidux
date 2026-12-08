//! Bounded local video channels. Decoding runs during shader preparation.

use anyhow::{Context, Result, ensure};
use std::io::{self, Read};
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::Arc;

pub(in crate::renderer) const WIDTH: u32 = 480;
pub(in crate::renderer) const HEIGHT: u32 = 270;
pub(super) const FPS: usize = 15;
const FRAME_BYTES: usize = WIDTH as usize * HEIGHT as usize * 4;

#[derive(Clone)]
pub(in crate::renderer) struct Clip(Arc<Vec<Vec<u8>>>);

impl Clip {
    pub(super) fn bytes(&self) -> usize {
        self.0.len() * FRAME_BYTES
    }

    pub(in crate::renderer) fn index(&self, seconds: f32) -> usize {
        (seconds.max(0.0) * FPS as f32) as usize % self.0.len()
    }

    pub(in crate::renderer) fn frame(&self, index: usize) -> &[u8] {
        &self.0[index]
    }
}

struct Decoder(Child);

impl Drop for Decoder {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

pub(super) fn load(path: &Path, vflip: bool, budget: usize) -> Result<Clip> {
    ensure!(path.is_file(), "Video channel needs a regular local file");
    let demuxer = match path
        .extension()
        .and_then(|ext| ext.to_str())
        .map(str::to_ascii_lowercase)
        .as_deref()
    {
        Some("mp4" | "m4v" | "mov") => "mov",
        Some("webm" | "mkv") => "matroska",
        _ => anyhow::bail!("Video channel needs an MP4, MOV, WebM or Matroska clip"),
    };
    let limit = (budget / FRAME_BYTES).min(FPS * 12);
    ensure!(
        limit > 0,
        "Video channel exceeds the remaining texture budget"
    );
    let mut filter = format!(
        "fps={FPS},scale={WIDTH}:{HEIGHT}:force_original_aspect_ratio=decrease,pad={WIDTH}:{HEIGHT}:(ow-iw)/2:(oh-ih)/2,setsar=1"
    );
    if vflip {
        filter.push_str(",vflip");
    }
    let mut decoder = Decoder(
        Command::new("ffmpeg")
            .args([
                "-nostdin",
                "-loglevel",
                "error",
                "-timelimit",
                "12",
                "-threads",
                "1",
                "-protocol_whitelist",
                "file",
                "-f",
                demuxer,
                "-i",
            ])
            .arg(path)
            .args([
                "-map",
                "0:v:0",
                "-an",
                "-sn",
                "-dn",
                "-filter_threads",
                "1",
                "-vf",
                &filter,
                "-frames:v",
                &(limit + 1).to_string(),
                "-pix_fmt",
                "rgba",
                "-threads",
                "1",
                "-f",
                "rawvideo",
                "-",
            ])
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .context("Shadertoy video channels require ffmpeg on PATH")?,
    );
    let mut read = decoder
        .0
        .stdout
        .take()
        .context("Missing video channel decoder output")?;
    let mut frames = Vec::new();
    loop {
        let mut frame = vec![0; FRAME_BYTES];
        if read.read(&mut frame[..1])? == 0 {
            break;
        }
        ensure!(
            frames.len() < limit,
            "Video channel clip is longer than the remaining frame budget"
        );
        read.read_exact(&mut frame[1..]).map_err(|error| {
            if error.kind() == io::ErrorKind::UnexpectedEof {
                anyhow::anyhow!("Video channel decoder ended within a frame")
            } else {
                error.into()
            }
        })?;
        frames.push(frame);
    }
    ensure!(
        decoder.0.wait()?.success() && !frames.is_empty(),
        "Cannot decode video channel"
    );
    Ok(Clip(Arc::new(frames)))
}
