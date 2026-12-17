use gst::prelude::*;
use gstreamer as gst;
use gstreamer_app as gst_app;
use std::sync::atomic::Ordering;
use tracing::{debug, info};

use super::appsink::{AppsinkNegotiatedState, maybe_log_decode_path, sample_to_video_frame};
use super::bus::attach_bus_watch;
use super::{PlayerEvent, PlayerEventKind, VideoFrame, VideoPlayer};

#[derive(Debug, Clone, Copy)]
pub struct VideoPrebufferProfile {
    pub set_state: std::time::Duration,
    pub state_wait: std::time::Duration,
    pub pull_preroll: std::time::Duration,
    pub set_state_result: &'static str,
    pub state_wait_settled: bool,
    pub current_state: gst::State,
    pub pending_state: gst::State,
}

pub struct VideoPrebufferResult {
    pub frame: Option<VideoFrame>,
    pub profile: VideoPrebufferProfile,
}

fn restart_pipeline_after_eos(
    pipeline: &gst::Element,
    _source_id: &str,
    _backend_kind: super::VideoBackendKind,
) -> Result<(), String> {
    if pipeline
        .seek_simple(
            gst::SeekFlags::FLUSH | gst::SeekFlags::KEY_UNIT,
            gst::ClockTime::ZERO,
        )
        .is_ok()
    {
        return Ok(());
    }

    Err("failed to seek to start after eos".to_string())
}

fn take_pipeline_error(pipeline: &gst::Element) -> Option<String> {
    let bus = pipeline.bus()?;
    let message = bus.pop_filtered(&[gst::MessageType::Error])?;
    let gst::MessageView::Error(error) = message.view() else {
        return None;
    };
    Some(format!(
        "error from {:?}: {} ({:?})",
        error.src().map(|source| source.path_string()),
        error.error(),
        error.debug()
    ))
}

#[derive(Debug, Clone, Copy, Default)]
pub struct AppsinkQueueLevels {
    pub buffers: u64,
    pub bytes: u64,
    pub time_ns: u64,
    pub input: u64,
    pub output: u64,
    pub dropped: u64,
}

impl VideoPlayer {
    pub fn prebuffer<F>(&mut self, should_abort: F) -> anyhow::Result<VideoPrebufferResult>
    where
        F: Fn() -> bool,
    {
        debug!("[VIDEO] {}: Pre-buffering video pipeline", self.source_id);
        if let Some(canvas) = self.canvas.as_mut() {
            let start = std::time::Instant::now();
            let frame = canvas.prebuffer(should_abort)?;
            return Ok(VideoPrebufferResult {
                frame: Some(frame),
                profile: VideoPrebufferProfile {
                    set_state: std::time::Duration::ZERO,
                    state_wait: std::time::Duration::ZERO,
                    pull_preroll: start.elapsed(),
                    set_state_result: "canvas-paused",
                    state_wait_settled: true,
                    current_state: gst::State::Paused,
                    pending_state: gst::State::VoidPending,
                },
            });
        }
        if let Some(native) = self.native.as_mut() {
            let pull_preroll_start = std::time::Instant::now();
            let frame = native.prebuffer(&should_abort)?;
            let pull_preroll = pull_preroll_start.elapsed();
            return Ok(VideoPrebufferResult {
                frame,
                profile: VideoPrebufferProfile {
                    set_state: std::time::Duration::ZERO,
                    state_wait: std::time::Duration::ZERO,
                    pull_preroll,
                    set_state_result: "native-paused",
                    state_wait_settled: true,
                    current_state: gst::State::Paused,
                    pending_state: gst::State::VoidPending,
                },
            });
        }
        if let Some(mpv) = self.mpv.as_mut() {
            let pull_preroll_start = std::time::Instant::now();
            let frame = mpv.prebuffer(should_abort)?;
            let pull_preroll = pull_preroll_start.elapsed();
            return Ok(VideoPrebufferResult {
                frame,
                profile: VideoPrebufferProfile {
                    set_state: std::time::Duration::ZERO,
                    state_wait: std::time::Duration::ZERO,
                    pull_preroll,
                    set_state_result: "mpv-paused",
                    state_wait_settled: true,
                    current_state: gst::State::Paused,
                    pending_state: gst::State::VoidPending,
                },
            });
        }
        let pipeline = self
            .pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for prebuffer"))?;
        let set_state_start = std::time::Instant::now();
        let ret = pipeline.set_state(gst::State::Paused)?;
        let set_state_duration = set_state_start.elapsed();
        match ret {
            gst::StateChangeSuccess::Success => debug!(
                "[VIDEO] {}: Pipeline state -> Paused (pre-roll complete)",
                self.source_id
            ),
            gst::StateChangeSuccess::Async => debug!(
                "[VIDEO] {}: Pipeline state -> Paused (Async, pre-buffering)",
                self.source_id
            ),
            _ => {}
        };
        let set_state_result = match ret {
            gst::StateChangeSuccess::Success => "success",
            gst::StateChangeSuccess::Async => "async",
            gst::StateChangeSuccess::NoPreroll => "no-preroll",
        };

        let state_wait_start = std::time::Instant::now();
        let remote =
            self.source_uri.starts_with("https://") || self.source_uri.starts_with("http://");
        // A remote demuxer can take longer than a local file to become ready.
        // Leave live sources that report NoPreroll on the normal live path,
        // but fail a stalled asynchronous network preroll before committing
        // a player that may otherwise remain in Ready indefinitely.
        let state_wait_budget = if remote {
            std::time::Duration::from_secs(15)
        } else {
            std::time::Duration::from_millis(1500)
        };
        let state_wait_slice = std::time::Duration::from_millis(50);
        let mut state_settled = false;
        let mut state_failed = false;
        let mut current = gst::State::Null;
        let mut pending = gst::State::VoidPending;
        while state_wait_start.elapsed() < state_wait_budget {
            if should_abort() {
                anyhow::bail!("prebuffer aborted");
            }

            let remaining = state_wait_budget.saturating_sub(state_wait_start.elapsed());
            let wait_slice = remaining.min(state_wait_slice);
            let (state_result, current_state, pending_state) =
                pipeline.state(gst::ClockTime::from_mseconds(wait_slice.as_millis() as u64));
            current = current_state;
            pending = pending_state;
            match state_result {
                Ok(gst::StateChangeSuccess::Async) => {}
                Ok(_) => {
                    state_settled = true;
                    break;
                }
                Err(_) => {
                    state_failed = true;
                    break;
                }
            }
        }
        let state_wait_duration = state_wait_start.elapsed();
        if state_failed {
            let detail = take_pipeline_error(pipeline)
                .unwrap_or_else(|| "pipeline rejected the Paused state".to_string());
            anyhow::bail!("GStreamer prebuffer failed: {detail}");
        }
        if remote && !state_settled && ret == gst::StateChangeSuccess::Async {
            let detail = take_pipeline_error(pipeline)
                .unwrap_or_else(|| "network preroll exceeded 15 seconds".to_string());
            anyhow::bail!("GStreamer prebuffer failed: {detail}");
        }
        if state_settled {
            debug!(
                "[VIDEO] {}: Pre-buffer state settled at {:?} (pending {:?})",
                self.source_id, current, pending
            );
        } else {
            debug!(
                "[VIDEO] {}: Timed out waiting for pre-buffer state ({:?} -> {:?})",
                self.source_id, current, pending
            );
        }

        if let Some(window) = self.playback_window {
            super::excerpts::seek_segment(pipeline, window)?;
        }
        let pull_preroll_start = std::time::Instant::now();
        let preroll_budget = std::time::Duration::from_millis(250);
        let preroll_slice = std::time::Duration::from_millis(50);
        let mut preroll = None;
        let mut negotiated_state = AppsinkNegotiatedState::default();
        if let Some(appsink) = self.appsink.as_ref() {
            while pull_preroll_start.elapsed() < preroll_budget {
                if should_abort() {
                    anyhow::bail!("prebuffer aborted");
                }

                let remaining = preroll_budget.saturating_sub(pull_preroll_start.elapsed());
                let wait_slice = remaining.min(preroll_slice);
                let Some(sample) = appsink
                    .try_pull_preroll(gst::ClockTime::from_mseconds(wait_slice.as_millis() as u64))
                else {
                    continue;
                };

                preroll = match sample_to_video_frame(
                    self.source_id.as_ref(),
                    sample,
                    self.session_id,
                    &mut negotiated_state,
                ) {
                    Ok(frame) => Some(frame),
                    Err(e) => {
                        debug!(
                            "[VIDEO] {}: Failed to decode preroll sample: {:?}",
                            self.source_id, e
                        );
                        None
                    }
                };
                break;
            }
        }
        let pull_preroll_duration = pull_preroll_start.elapsed();

        let profile = VideoPrebufferProfile {
            set_state: set_state_duration,
            state_wait: state_wait_duration,
            pull_preroll: pull_preroll_duration,
            set_state_result,
            state_wait_settled: state_settled,
            current_state: current,
            pending_state: pending,
        };

        debug!(
            "[VIDEO] {}: Pre-buffer timings set_state {:.1}ms ({}) + wait_state {:.1}ms settled={} current={:?} pending={:?} + pull_preroll {:.1}ms preroll_frame={}",
            self.source_id,
            profile.set_state.as_secs_f64() * 1000.0,
            profile.set_state_result,
            profile.state_wait.as_secs_f64() * 1000.0,
            profile.state_wait_settled,
            profile.current_state,
            profile.pending_state,
            profile.pull_preroll.as_secs_f64() * 1000.0,
            preroll.is_some()
        );

        if preroll.is_some() && !self.first_frame_logged.swap(true, Ordering::SeqCst) {
            let duration = self.start_time.elapsed();
            info!(
                "[ASSET] {}: First video frame produced in {:.3}ms (preroll)",
                self.source_id,
                duration.as_secs_f64() * 1000.0
            );
        }
        if let Some(frame) = preroll.as_ref() {
            maybe_log_decode_path(self.source_id.as_ref(), frame, &self.decode_path_logged);
        }

        Ok(VideoPrebufferResult {
            frame: preroll,
            profile,
        })
    }

    pub fn start(&mut self) -> anyhow::Result<()> {
        self.start_with_pause(false)
    }

    /// Initialize backend workers without advancing media before session commit.
    pub fn start_with_pause(&mut self, paused: bool) -> anyhow::Result<()> {
        if let Some(canvas) = &self.canvas {
            canvas.set_paused(paused);
            self.is_running.store(true, Ordering::SeqCst);
            return Ok(());
        }
        if self.is_running.load(Ordering::SeqCst) {
            return if paused { self.pause() } else { self.resume() };
        }
        info!(
            "[VIDEO] {}: Starting playback for {}",
            self.source_id,
            self.pipeline
                .as_ref()
                .map(|pipeline| pipeline.name().to_string())
                .unwrap_or_else(|| self.backend_label().to_string())
        );
        self.log_backend_snapshot("start");

        if let Some(native) = self.native.as_ref() {
            native.start(paused);
            if let Some(position_ns) = self.pending_start_position_ns.take() {
                native.seek_to_position_ns(position_ns);
            }
            self.is_running.store(true, Ordering::SeqCst);
            return Ok(());
        }
        if let Some(mpv) = self.mpv.as_mut() {
            mpv.start(paused)?;
            if let Some(position_ns) = self.pending_start_position_ns.take()
                && let Err(e) = mpv.seek_to_position_ns(position_ns)
            {
                debug!(
                    "[VIDEO] {}: libmpv startup seek to {:.1}ms was skipped after start: {}",
                    self.source_id,
                    position_ns as f64 / 1_000_000.0,
                    e
                );
            }
            self.is_running.store(true, Ordering::SeqCst);
            return Ok(());
        }

        let pipeline = self
            .pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for start"))?;
        let target_state = if paused {
            gst::State::Paused
        } else {
            gst::State::Playing
        };
        let ret = pipeline.set_state(target_state)?;
        let duration = self.start_time.elapsed();
        match ret {
            gst::StateChangeSuccess::Success => info!(
                "[VIDEO] {}: Pipeline state -> {:?} in {:.3}ms",
                self.source_id,
                target_state,
                duration.as_secs_f64() * 1000.0
            ),
            gst::StateChangeSuccess::Async => info!(
                "[VIDEO] {}: Pipeline state -> {:?} (Async) in {:.3}ms",
                self.source_id,
                target_state,
                duration.as_secs_f64() * 1000.0
            ),
            gst::StateChangeSuccess::NoPreroll => info!(
                "[VIDEO] {}: Pipeline state -> {:?} (Live) in {:.3}ms",
                self.source_id,
                target_state,
                duration.as_secs_f64() * 1000.0
            ),
        }

        self.install_bus_watch()?;
        if let Some(position_ns) = self.pending_start_position_ns.take()
            && let Err(e) = self.seek_to_position_ns(position_ns)
        {
            debug!(
                "[VIDEO] {}: startup seek to {:.1}ms was skipped after start: {}",
                self.source_id,
                position_ns as f64 / 1_000_000.0,
                e
            );
        }
        self.is_running.store(true, Ordering::SeqCst);
        Ok(())
    }

    fn install_bus_watch(&mut self) -> anyhow::Result<()> {
        self.remove_bus_watch();
        let pipeline = self
            .pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for bus watch"))?;
        let bus = pipeline
            .bus()
            .ok_or_else(|| anyhow::anyhow!("Pipeline has no bus"))?;
        let pipeline = pipeline.clone();
        let source_id = self.source_id.clone();
        let player_event_tx = self.player_event_tx.clone();
        let session_id = self.session_id;
        let backend_kind = self.backend_kind;
        let import_recovery_enabled = self.appsink_import_recovery_enabled;

        let loop_window = std::sync::Arc::new(parking_lot::Mutex::new(self.playback_window));
        let watched_window = loop_window.clone();
        let watch = bus.create_watch(
            Some(&format!("kaleidux-bus-{}", source_id)),
            gst::glib::Priority::DEFAULT,
            move |_bus, msg| {
                use gst::MessageView;

                if crate::observability::trace_all::trace_all_enabled() {
                    tracing::trace!(
                        "[TRACE5][GST-BUS] output={} session={} backend={:?} type={:?} src={:?} seqnum={:?}",
                        source_id,
                        session_id,
                        backend_kind,
                        msg.type_(),
                        msg.src().map(|src| src.path_string()),
                        msg.seqnum()
                    );
                }

                match msg.view() {
                    MessageView::StateChanged(s)
                        if s.src()
                            .as_ref()
                            .map(|src| {
                                std::ptr::eq(
                                    src.as_ptr() as *const std::ffi::c_void,
                                    pipeline.as_ptr() as *const std::ffi::c_void,
                                )
                            })
                            .unwrap_or(false) =>
                    {
                        debug!(
                            "[VIDEO] {}: Pipeline state changed from {:?} to {:?}",
                            source_id,
                            s.old(),
                            s.current()
                        );
                    }
                    MessageView::Eos(..) => {
                        let playback_window = *watched_window.lock();
                        let _ = player_event_tx.blocking_send(PlayerEvent {
                            source_id: source_id.to_string(),
                            session_id,
                            backend_kind,
                            kind: PlayerEventKind::Eos,
                            reason: "eos".to_string(),
                        });
                        if let Err(reason) =
                            playback_window.map_or_else(|| restart_pipeline_after_eos(&pipeline, source_id.as_ref(), backend_kind), |window| super::excerpts::seek_segment(&pipeline, window).map_err(|error| error.to_string()))
                        {
                            let _ = player_event_tx.blocking_send(PlayerEvent {
                                source_id: source_id.to_string(),
                                session_id,
                                backend_kind,
                                kind: PlayerEventKind::FatalLifecycle,
                                reason: reason.clone(),
                            });
                            tracing::error!("[VIDEO] {}: {}", source_id, reason);
                            return gst::glib::ControlFlow::Break;
                        }
                    }
                    MessageView::SegmentDone(..) => {
                        let playback_window = *watched_window.lock();
                        let source = source_id.clone();
                        let events = player_event_tx.clone();
                        // SegmentDone may arrive before the last queued frame.
                        // A nonflushing seek preserves that tail. call_async keeps
                        // a paused seek from blocking the shared GLib dispatcher.
                        pipeline.call_async(move |pipeline| {
                            let result = playback_window.map_or_else(
                                || restart_pipeline_after_eos(pipeline, source.as_ref(), backend_kind),
                                |window| super::excerpts::seek_segment_with_flush(pipeline, window, false).map_err(|error| error.to_string()));
                            if let Err(reason) = result {
                                let _ = events.try_send(PlayerEvent {
                                    source_id: source.to_string(), session_id, backend_kind,
                                    kind: PlayerEventKind::FatalLifecycle, reason,
                                });
                            }
                        });
                    }
                    MessageView::Error(err) => {
                        let error_msg = format!(
                            "Error from {:?}: {} ({:?})",
                            err.src().map(|s| s.path_string()),
                            err.error(),
                            err.debug()
                        );
                        tracing::error!("[VIDEO] {}: {}", source_id, error_msg);
                        let _ = player_event_tx.blocking_send(PlayerEvent {
                            source_id: source_id.to_string(),
                            session_id,
                            backend_kind,
                            kind: if import_recovery_enabled && super::import_caps::appsink_import_failed() {
                                PlayerEventKind::ImportFailure
                            } else {
                                PlayerEventKind::Error
                            },
                            reason: error_msg,
                        });
                        return gst::glib::ControlFlow::Break;
                    }
                    _ => {}
                }

                gst::glib::ControlFlow::Continue
            },
        );

        self.bus_watch = Some(attach_bus_watch(watch, loop_window));
        Ok(())
    }

    fn remove_bus_watch(&mut self) {
        if let Some(watch) = self.bus_watch.take() {
            watch.remove();
        }
    }

    pub fn stop(&mut self) -> anyhow::Result<()> {
        self.request_stop()
    }

    pub fn appsink_queue_levels(&self) -> Option<AppsinkQueueLevels> {
        let appsink = self.appsink.as_ref()?;
        appsink.find_property("current-level-buffers")?;

        Some(AppsinkQueueLevels {
            buffers: appsink.property::<u64>("current-level-buffers"),
            bytes: appsink
                .find_property("current-level-bytes")
                .map(|_| appsink.property::<u64>("current-level-bytes"))
                .unwrap_or_default(),
            time_ns: appsink
                .find_property("current-level-time")
                .map(|_| appsink.property::<u64>("current-level-time"))
                .unwrap_or_default(),
            input: appsink
                .find_property("in")
                .map(|_| appsink.property::<u64>("in"))
                .unwrap_or_default(),
            output: appsink
                .find_property("out")
                .map(|_| appsink.property::<u64>("out"))
                .unwrap_or_default(),
            dropped: appsink
                .find_property("dropped")
                .map(|_| appsink.property::<u64>("dropped"))
                .unwrap_or_default(),
        })
    }

    pub fn request_stop(&mut self) -> anyhow::Result<()> {
        let was_running = self.is_running.swap(false, Ordering::SeqCst);
        self.remove_bus_watch();
        self.accept_samples.store(false, Ordering::SeqCst);
        self.frame_mailbox
            .clear_session(self.source_id.as_ref(), self.session_id);
        if let Some(canvas) = &mut self.canvas {
            canvas.stop();
            return Ok(());
        }
        if let Some(native) = self.native.as_mut() {
            native.stop()?;
            return Ok(());
        }
        if let Some(mpv) = self.mpv.as_mut() {
            mpv.stop()?;
            return Ok(());
        }
        let Some(pipeline) = self.pipeline.as_ref() else {
            return Ok(());
        };
        if let Some(bus) = pipeline.bus() {
            bus.unset_sync_handler();
        }
        if gst::version() >= (1, 16, 3, 0)
            && let Some(appsink) = self.appsink.as_ref()
        {
            appsink.set_callbacks(gst_app::AppSinkCallbacks::builder().build());
        }
        if was_running {
            info!(
                "[VIDEO] {}: Stopping video playback (session={} backend={})",
                self.source_id,
                self.session_id,
                self.backend_label()
            );
            // Fade audio before teardown to prevent clicks on audio-enabled pipelines.
            pipeline.set_property("volume", 0.0);
        }

        // Pause first (transition to Ready state first helps cleanup).
        let _ = pipeline.set_state(gst::State::Paused);

        // Always force Null, even for players that never fully entered Playing.
        // Prebuffered or failed-start pipelines can still hold decoder state.
        pipeline.set_state(gst::State::Null)?;
        Ok(())
    }

    pub fn set_volume(&mut self, volume: f64) {
        if let Some(native) = self.native.as_mut() {
            native.set_volume(volume);
            return;
        }
        if let Some(mpv) = self.mpv.as_ref() {
            mpv.set_volume(volume);
            return;
        }
        if let Some(pipeline) = self.pipeline.as_ref()
            && pipeline.find_property("volume").is_some()
        {
            pipeline.set_property("volume", volume);
        }
    }

    pub fn pause(&self) -> anyhow::Result<()> {
        if let Some(canvas) = &self.canvas {
            canvas.set_paused(true);
            return Ok(());
        }
        if let Some(native) = self.native.as_ref() {
            native.pause();
            return Ok(());
        }
        if let Some(mpv) = self.mpv.as_ref() {
            return mpv.pause();
        }
        self.pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for pause"))?
            .set_state(gst::State::Paused)?;
        Ok(())
    }

    pub fn resume(&self) -> anyhow::Result<()> {
        if let Some(canvas) = &self.canvas {
            canvas.set_paused(false);
            return Ok(());
        }
        if let Some(native) = self.native.as_ref() {
            native.resume();
            return Ok(());
        }
        if let Some(mpv) = self.mpv.as_ref() {
            return mpv.resume();
        }
        self.pipeline
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("GStreamer pipeline missing for resume"))?
            .set_state(gst::State::Playing)?;
        Ok(())
    }
}

impl Drop for VideoPlayer {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
