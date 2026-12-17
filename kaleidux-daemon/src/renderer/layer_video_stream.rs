//! A demand-driven decoder for video stored inside local Workshop textures.

use super::{Clip, FPS, FRAME_BYTES, HEIGHT, WIDTH};
use anyhow::{Context, Result, ensure};
use parking_lot::Mutex;
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsRawFd, FromRawFd};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::sync::mpsc::{Receiver, SyncSender, TrySendError, sync_channel};

pub(crate) struct Source {
    file: File,
    bytes: usize,
}

impl Source {
    pub(super) fn new(bytes: &[u8], budget: usize) -> Result<Self> {
        let retained = bytes.len() + 3 * FRAME_BYTES;
        ensure!(
            retained <= budget,
            "Embedded video texture exceeds the remaining layer budget"
        );
        // SAFETY: The name is a NUL-terminated string with static storage.
        let fd = unsafe { libc::memfd_create(c"kaleidux-tex-video".as_ptr(), libc::MFD_CLOEXEC) };
        if fd < 0 {
            return Err(io::Error::last_os_error()).context("Allocate video texture source");
        }
        // SAFETY: memfd_create returned a new descriptor. File takes ownership.
        let mut file = unsafe { File::from_raw_fd(fd) };
        file.write_all(bytes)?;
        Ok(Self {
            file,
            bytes: retained,
        })
    }

    pub(super) fn bytes(&self) -> usize {
        self.bytes
    }

    fn decoder(&self) -> Result<Child> {
        let path = format!("/proc/{}/fd/{}", std::process::id(), self.file.as_raw_fd());
        let filter = format!("fps={FPS},scale={WIDTH}:{HEIGHT},setsar=1");
        Command::new("ffmpeg")
            .args([
                "-nostdin",
                "-loglevel",
                "error",
                "-threads",
                "1",
                "-protocol_whitelist",
                "file",
                "-stream_loop",
                "-1",
                "-f",
                "mov",
                "-i",
                &path,
                "-map",
                "0:v:0",
                "-an",
                "-sn",
                "-dn",
                "-filter_threads",
                "1",
                "-vf",
                &filter,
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
            .context("Start FFmpeg for the embedded video texture")
    }
}

pub(in crate::renderer) struct Playback {
    kind: PlaybackKind,
    last_index: Option<usize>,
}

enum PlaybackKind {
    Cached(Arc<Vec<Vec<u8>>>),
    Stream(Stream),
    Closed,
}

impl Playback {
    pub(super) fn new(clip: Clip) -> Self {
        let kind = match clip {
            Clip::Cached(frames) => PlaybackKind::Cached(frames),
            Clip::Embedded(source) => match Stream::open(source) {
                Ok(stream) => PlaybackKind::Stream(stream),
                Err(error) => {
                    tracing::warn!("[WORKSHOP] {error:#}");
                    PlaybackKind::Closed
                }
            },
        };
        Self {
            kind,
            last_index: None,
        }
    }

    pub(in crate::renderer) fn with_frame(&mut self, seconds: f32, upload: impl FnOnce(&[u8])) {
        let index = (seconds.max(0.0) * FPS as f32) as usize;
        match &mut self.kind {
            PlaybackKind::Cached(frames) => {
                let index = index % frames.len();
                if self.last_index != Some(index) {
                    self.last_index = Some(index);
                    upload(&frames[index]);
                }
            }
            PlaybackKind::Stream(stream) => {
                if self.last_index != Some(index) && stream.demand.try_send(index).is_ok() {
                    self.last_index = Some(index);
                }
                if let Ok(frame) = stream.ready.try_recv() {
                    upload(&frame);
                    let _ = stream.recycle.try_send(frame);
                }
            }
            PlaybackKind::Closed => {}
        }
    }
}

#[derive(Default)]
struct DecoderState {
    stopped: bool,
    child: Option<Child>,
}

struct Stream {
    demand: SyncSender<usize>,
    ready: Receiver<Vec<u8>>,
    recycle: SyncSender<Vec<u8>>,
    decoder: Arc<Mutex<DecoderState>>,
}

impl Stream {
    fn open(source: Arc<Source>) -> Result<Self> {
        let decoder = Arc::new(Mutex::new(DecoderState::default()));
        let state = Arc::clone(&decoder);
        let (demand, requests) = sync_channel(1);
        let (frames, ready) = sync_channel(1);
        let (recycle, returned) = sync_channel(1);
        std::thread::Builder::new()
            .name("kld-workshop-video".into())
            .spawn(move || {
                let result = play(&state, &source, requests, frames, returned);
                let (stopped, child) = {
                    let mut state = state.lock();
                    (state.stopped, state.child.take())
                };
                if let Some(mut child) = child {
                    let _ = child.kill();
                    let _ = child.wait();
                }
                if let Err(error) = result
                    && !stopped
                {
                    tracing::warn!("[WORKSHOP] Video texture ended: {error:#}");
                }
            })?;
        Ok(Self {
            decoder,
            demand,
            ready,
            recycle,
        })
    }
}

impl Drop for Stream {
    fn drop(&mut self) {
        let mut state = self.decoder.lock();
        state.stopped = true;
        if let Some(child) = &mut state.child {
            // Wake the worker if it is blocked on the child stdout. It reaps the child.
            let _ = child.kill();
        }
    }
}

fn play(
    decoder: &Mutex<DecoderState>,
    source: &Source,
    requests: Receiver<usize>,
    frames: SyncSender<Vec<u8>>,
    returned: Receiver<Vec<u8>>,
) -> Result<()> {
    let mut child = source.decoder()?;
    let mut stdout = child
        .stdout
        .take()
        .context("Missing video texture decoder output")?;
    {
        let mut state = decoder.lock();
        if state.stopped {
            drop(state);
            let _ = child.kill();
            let _ = child.wait();
            return Ok(());
        }
        state.child = Some(child);
    }
    let mut scratch = vec![0; FRAME_BYTES];
    let mut previous = None;
    while let Ok(requested) = requests.recv() {
        if decoder.lock().stopped {
            break;
        }
        let step = previous.map_or(1, |last| requested.saturating_sub(last).min(3));
        if step == 0 {
            continue;
        }
        // If an output was paused or hidden, resume from the current frame
        // without decoding every frame from the time it was invisible.
        for _ in 0..step {
            stdout
                .read_exact(&mut scratch)
                .context("Decode embedded texture frame")?;
        }
        previous = Some(requested);
        match frames.try_send(scratch) {
            Ok(()) => scratch = returned.try_recv().unwrap_or_else(|_| vec![0; FRAME_BYTES]),
            Err(TrySendError::Full(frame)) => scratch = frame,
            Err(TrySendError::Disconnected(_)) => break,
        }
    }
    Ok(())
}
