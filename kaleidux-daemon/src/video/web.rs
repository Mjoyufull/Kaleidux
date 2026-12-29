//! Pulls frames from HTML and Workshop helpers only while their canvas can render.

use super::canvas::FrameStream;
use anyhow::Result;
use std::path::Path;

pub(crate) fn is_web_path(path: &Path) -> bool {
    path.extension().is_some_and(|suffix| {
        suffix.eq_ignore_ascii_case("html") || suffix.eq_ignore_ascii_case("htm")
    }) && !crate::media_source::MediaSource::is_virtual(path)
}

#[cfg(not(feature = "wallpaper-web"))]
pub(super) fn run(
    _: &Path,
    _: u64,
    _: Option<(u32, u32)>,
    _: [u32; 2],
    _: Option<u32>,
    _: u8,
    _: &mut FrameStream,
) -> Result<()> {
    anyhow::bail!("HTML wallpapers require the wallpaper-web build feature")
}

#[cfg(feature = "wallpaper-web")]
pub(super) use helper::run;

#[cfg(feature = "wallpaper-web")]
mod helper {
    use super::*;
    use crate::video::canvas::WebWake;
    use crate::video::{VideoFrame, VideoFrameFormat, VideoFrameStorage, VideoGeometry};
    use anyhow::Context;
    use std::io::{ErrorKind, Read, Write};
    use std::os::fd::AsRawFd;
    use std::process::{Child, ChildStdout, Command, Stdio};
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    struct Browser(Child, bool);

    impl Drop for Browser {
        fn drop(&mut self) {
            if self.1 {
                // Closing the request pipe lets the scene flush localStorage.
                let deadline = Instant::now() + Duration::from_millis(500);
                while Instant::now() < deadline {
                    match self.0.try_wait() {
                        Ok(Some(_)) => return,
                        Ok(None) => std::thread::sleep(Duration::from_millis(5)),
                        Err(_) => break,
                    }
                }
            }
            let _ = self.0.kill();
            let _ = self.0.wait();
        }
    }

    pub(crate) fn run(
        path: &Path,
        session_id: u64,
        size: Option<(u32, u32)>,
        max_size: [u32; 2],
        fps: Option<u32>,
        volume: u8,
        stream: &mut FrameStream,
    ) -> Result<()> {
        let path = path.canonicalize()?;
        anyhow::ensure!(path.is_file(), "Canvas wallpaper must be a regular file");
        let (width, height) = size.unwrap_or((1280, 720));
        let scale = (f64::from(max_size[0]) / f64::from(width.max(1)))
            .min(f64::from(max_size[1]) / f64::from(height.max(1)))
            .min(1.0);
        let width = (f64::from(width) * scale).round().max(1.0) as u32;
        let height = (f64::from(height) * scale).round().max(1.0) as u32;
        let fps = fps.unwrap_or(30).clamp(1, 120);
        let interval = Duration::from_secs_f64(1.0 / f64::from(fps));
        let workshop = crate::scene::uses_workshop_renderer(&path);
        let mut command = if workshop {
            let renderer =
                crate::scene::workshop_renderer().context("Workshop renderer is unavailable")?;
            let mut command = Command::new(renderer);
            command
                .arg(path)
                .args([width.to_string(), height.to_string(), volume.to_string()]);
            command.stderr(Stdio::inherit());
            command
        } else {
            let mut command = Command::new(
                std::env::var_os("KLD_WEB_PYTHON").unwrap_or_else(|| "python3".into()),
            );
            command
                .args(["-u", "-c", include_str!("web_helper.py")])
                .arg(path)
                .args([
                    width.to_string(),
                    height.to_string(),
                    fps.to_string(),
                    volume.to_string(),
                ])
                .arg(include_str!("web_bridge.js"));
            command.stderr(Stdio::null());
            command
        };
        let context = if workshop {
            "Start the configured Workshop renderer"
        } else {
            "HTML playback needs Python 3, GTK 3 and WebKitGTK 4.1"
        };
        let mut browser = Browser(
            command
                .stdin(Stdio::piped())
                .stdout(Stdio::piped())
                .spawn()
                .context(context)?,
            workshop,
        );
        let mut input = browser
            .0
            .stdin
            .take()
            .context("Browser input unavailable")?;
        let mut output = browser
            .0
            .stdout
            .take()
            .context("Browser output unavailable")?;
        let frame_bytes = width as usize * height as usize * 4;
        // Only retain one reusable frame in the producer. A busy mailbox or
        // renderer keeps its own immutable allocation while the next frame
        // is read into a replacement.
        let mut reusable_pixels: Option<Arc<Vec<u8>>> = None;
        let mut position_ns = 0_u64;
        let mut notified_paused = true;
        let mut request = Vec::with_capacity(512);
        loop {
            let started = Instant::now();
            if let Some(signals) = stream.take_web_inputs() {
                request.clear();
                serde_json::to_writer(&mut request, &signals)?;
                request.push(b'\n');
                input.write_all(&request)?;
            } else {
                input.write_all(b"R\n")?;
            }
            let mut status = [0];
            if !read_frame(&mut output, &mut status, stream)? {
                return Ok(());
            }
            match status[0] {
                b'F' => {
                    let pixels =
                        reusable_pixels.get_or_insert_with(|| Arc::new(vec![0; frame_bytes]));
                    if Arc::get_mut(pixels).is_none() {
                        *pixels = Arc::new(vec![0; frame_bytes]);
                    }
                    let writable =
                        Arc::get_mut(pixels).expect("canvas frame storage is uniquely owned");
                    if !read_frame(&mut output, writable, stream)? {
                        return Ok(());
                    }
                    let frame = VideoFrame {
                        storage: VideoFrameStorage::Cpu(pixels.clone()),
                        width,
                        height,
                        stride: width * 4,
                        format: VideoFrameFormat::Rgba,
                        session_id,
                        pts_ns: Some(position_ns),
                        duration_ns: Some(interval.as_nanos() as u64),
                        color: Default::default(),
                        geometry: VideoGeometry::for_dimensions(width, height),
                    };
                    if !stream.publish(frame) {
                        return Ok(());
                    }
                }
                b'I' => reusable_pixels = None,
                _ => anyhow::bail!("Invalid canvas renderer frame status"),
            }
            loop {
                match stream.wait_web(interval.saturating_sub(started.elapsed()), notified_paused) {
                    WebWake::Frame => break,
                    WebWake::Paused(paused) => {
                        notified_paused = paused;
                        if paused {
                            reusable_pixels = None;
                        }
                        input.write_all(if paused { b"P\n" } else { b"C\n" })?;
                    }
                    WebWake::Stopped => return Ok(()),
                }
            }
            position_ns = position_ns.saturating_add(interval.as_nanos() as u64);
        }
    }

    fn read_frame(
        output: &mut ChildStdout,
        mut data: &mut [u8],
        stream: &FrameStream,
    ) -> Result<bool> {
        let deadline = Instant::now() + Duration::from_secs(6);
        let mut descriptor = libc::pollfd {
            fd: output.as_raw_fd(),
            events: libc::POLLIN,
            revents: 0,
        };
        while !data.is_empty() && !stream.stopped() {
            anyhow::ensure!(
                Instant::now() < deadline,
                "Canvas renderer did not produce a frame"
            );
            // SAFETY: This call only reads and updates the live poll descriptor.
            let ready = unsafe { libc::poll(&mut descriptor, 1, 50) };
            if ready == -1 {
                let error = std::io::Error::last_os_error();
                if error.kind() == ErrorKind::Interrupted {
                    continue;
                }
                return Err(error.into());
            }
            if ready > 0 {
                let read = output.read(data)?;
                anyhow::ensure!(
                    read > 0,
                    "HTML renderer exited. Check Python GI, GTK 3, WebKitGTK 4.1 and the display session"
                );
                data = &mut data[read..];
            }
        }
        Ok(data.is_empty())
    }
}
