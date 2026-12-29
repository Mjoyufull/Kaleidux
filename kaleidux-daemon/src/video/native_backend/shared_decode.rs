use super::control::NativePlaybackControl;
use super::decode::{self, NativeDecodeConfig};
use crate::metrics::PerformanceMetrics;
use crate::observability::video_backend::VideoBackendMetricKind;
use crate::video::{
    LatestFrameMailbox, PlayerEvent, PlayerEventKind, VideoBackendKind, VideoFrame,
};
use once_cell::sync::Lazy;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender};
use std::sync::{Arc, Weak};
use std::thread::JoinHandle;
use std::time::Instant;
use tracing::{debug, info};

#[derive(Clone, PartialEq, Eq, Hash)]
struct SharedDecodeKey {
    source: crate::media_source::PlaybackSource,
    group_id: u64,
    playback_window: Option<crate::media_source::PlaybackWindow>,
}

static SHARED_DECODERS: Lazy<Mutex<HashMap<SharedDecodeKey, Weak<SharedDecodeSession>>>> =
    Lazy::new(|| Mutex::new(HashMap::new()));

pub(super) struct NativeSubscriber {
    source_id: Arc<String>,
    source_key: Arc<str>,
    session_id: u64,
    mailbox: LatestFrameMailbox,
    event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
    metrics: Arc<PerformanceMetrics>,
    first_frame_tx: SyncSender<VideoFrame>,
    first_frame_sent: AtomicBool,
    active: AtomicBool,
    paused: AtomicBool,
    started: AtomicBool,
    volume: AtomicU64,
    publish_interval_ns: u64,
    last_publish_ns: AtomicU64,
    creation_start: Instant,
}

struct FanoutState {
    subscribers: HashMap<u64, Arc<NativeSubscriber>>,
    latest_frame: Option<VideoFrame>,
}

pub(super) struct NativeDecodeFanout {
    state: Mutex<FanoutState>,
    primary: Arc<NativeSubscriber>,
    subscriber_count: AtomicUsize,
    publish_interval_ns: AtomicU64,
    fatal_error: Mutex<Option<String>>,
}

pub(super) struct SharedDecodeSession {
    key: SharedDecodeKey,
    pub(super) control: Arc<NativePlaybackControl>,
    fanout: Arc<NativeDecodeFanout>,
    worker: Mutex<Option<JoinHandle<()>>>,
    stopping: AtomicBool,
    finished: Arc<AtomicBool>,
}

pub(super) struct AcquireRequest {
    pub source: crate::media_source::PlaybackSource,
    pub source_id: Arc<String>,
    pub session_id: u64,
    pub group_id: u64,
    pub mailbox: LatestFrameMailbox,
    pub event_tx: tokio::sync::mpsc::Sender<PlayerEvent>,
    pub metrics: Arc<PerformanceMetrics>,
    pub max_publish_fps: Option<u32>,
    pub creation_start: Instant,
    pub worker_name: String,
    pub volume: f64,
    pub playback_window: Option<crate::media_source::PlaybackWindow>,
}

impl SharedDecodeSession {
    pub(super) fn group_id(&self) -> u64 {
        self.key.group_id
    }

    pub(super) fn acquire(
        request: AcquireRequest,
    ) -> anyhow::Result<(Arc<Self>, Receiver<VideoFrame>)> {
        let (first_frame_tx, first_frame_rx) = std::sync::mpsc::sync_channel(1);
        let subscriber = Arc::new(NativeSubscriber {
            source_id: request.source_id.clone(),
            source_key: Arc::from(request.source_id.as_str()),
            session_id: request.session_id,
            mailbox: request.mailbox,
            event_tx: request.event_tx,
            metrics: request.metrics.clone(),
            first_frame_tx,
            first_frame_sent: AtomicBool::new(false),
            active: AtomicBool::new(true),
            paused: AtomicBool::new(true),
            started: AtomicBool::new(false),
            volume: AtomicU64::new(request.volume.clamp(0.0, 1.0).to_bits()),
            publish_interval_ns: super::super::publish_interval_ns(request.max_publish_fps)
                .unwrap_or_default(),
            last_publish_ns: AtomicU64::new(super::super::NEVER_PUBLISHED_NS),
            creation_start: request.creation_start,
        });
        let key = SharedDecodeKey {
            source: request.source.clone(),
            group_id: request.group_id,
            playback_window: request.playback_window.filter(|window| window.start_ns > 0),
        };

        let mut registry = SHARED_DECODERS.lock();
        registry.retain(|_, session| session.strong_count() > 0);
        if let Some(session) = registry.get(&key).and_then(Weak::upgrade)
            && !session.stopping.load(Ordering::Acquire)
            && !session.finished.load(Ordering::Acquire)
            && session.fatal_error().is_none()
        {
            session.fanout.add_subscriber(subscriber);
            info!(
                "[NATIVE-SHARED] {} session={} joined decode group {:x}; subscribers={}",
                request.source_id,
                request.session_id,
                request.group_id,
                session.fanout.subscriber_count()
            );
            return Ok((session, first_frame_rx));
        }

        let control = Arc::new(NativePlaybackControl::new());
        if let Some(window) = request.playback_window {
            control.set_window(window)?;
        }
        let fanout = Arc::new(NativeDecodeFanout::new(subscriber));
        let finished = Arc::new(AtomicBool::new(false));
        let session = Arc::new(Self {
            key: key.clone(),
            control: control.clone(),
            fanout: fanout.clone(),
            worker: Mutex::new(None),
            stopping: AtomicBool::new(false),
            finished: finished.clone(),
        });
        let config = NativeDecodeConfig {
            source: request.source,
            source_id: request.source_id,
            session_id: request.session_id,
            fanout,
            metrics: request.metrics,
            control,
            creation_start: request.creation_start,
        };
        let worker = std::thread::Builder::new()
            .name(request.worker_name)
            .spawn(move || {
                decode::run(config);
                finished.store(true, Ordering::Release);
            })?;
        *session.worker.lock() = Some(worker);
        registry.insert(key, Arc::downgrade(&session));
        debug!(
            "[NATIVE-SHARED] created decode group {:x} for {}",
            request.group_id, session.key.source.uri
        );
        Ok((session, first_frame_rx))
    }

    pub(super) fn set_paused(&self, session_id: u64, paused: bool) {
        let state = self.fanout.state.lock();
        if let Some(subscriber) = state.subscribers.get(&session_id) {
            subscriber.paused.store(paused, Ordering::Release);
        }
        self.update_playback(&state);
    }

    pub(super) fn start(&self, session_id: u64, paused: bool) {
        let state = self.fanout.state.lock();
        if let Some(subscriber) = state.subscribers.get(&session_id) {
            subscriber.started.store(true, Ordering::Release);
            subscriber.paused.store(paused, Ordering::Release);
        }
        self.update_playback(&state);
    }

    fn update_playback(&self, state: &FanoutState) {
        let volume = state
            .subscribers
            .values()
            .filter(|subscriber| {
                subscriber.started.load(Ordering::Acquire)
                    && !subscriber.paused.load(Ordering::Acquire)
            })
            .map(|subscriber| f64::from_bits(subscriber.volume.load(Ordering::Acquire)))
            .fold(0.0f64, f64::max);
        // One audio stream per shared decode group avoids duplicate playback
        // when synchronized outputs use the same source.
        self.control.set_volume(volume);
        self.fanout.update_publish_interval(state);
        if state.subscribers.values().all(|subscriber| {
            !subscriber.started.load(Ordering::Acquire) || subscriber.paused.load(Ordering::Acquire)
        }) {
            self.control.pause();
        } else {
            self.control.play();
        }
    }

    pub(super) fn set_volume(&self, session_id: u64, volume: f64) {
        let state = self.fanout.state.lock();
        if let Some(subscriber) = state.subscribers.get(&session_id) {
            subscriber
                .volume
                .store(volume.clamp(0.0, 1.0).to_bits(), Ordering::Release);
        }
        self.update_playback(&state);
    }

    pub(super) fn release(self: &Arc<Self>, session_id: u64) -> anyhow::Result<()> {
        let mut registry = SHARED_DECODERS.lock();
        if !self.fanout.remove_subscriber(session_id) || self.fanout.subscriber_count() != 0 {
            self.update_playback(&self.fanout.state.lock());
            return Ok(());
        }
        if self.stopping.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        if registry
            .get(&self.key)
            .and_then(Weak::upgrade)
            .is_some_and(|registered| Arc::ptr_eq(&registered, self))
        {
            registry.remove(&self.key);
        }
        drop(registry);
        self.control.stop();
        if let Some(worker) = self.worker.lock().take() {
            worker.join().map_err(|panic| {
                anyhow::anyhow!("shared native decoder thread panicked: {panic:?}")
            })?;
        }
        Ok(())
    }

    pub(super) fn fatal_error(&self) -> Option<String> {
        self.fanout.fatal_error()
    }

    pub(super) fn is_finished(&self) -> bool {
        self.finished.load(Ordering::Acquire)
    }

    pub(super) fn has_active_peer_subscribers(&self, session_id: u64) -> bool {
        let state = self.fanout.state.lock();
        state.subscribers.values().any(|subscriber| {
            subscriber.session_id != session_id && subscriber.active.load(Ordering::Acquire)
        })
    }

    pub(super) fn restart_if_solo(&self, session_id: u64, paused: bool) -> bool {
        // acquire() adds subscribers under this same state lock. Checking and
        // enqueueing the seek together prevents resetting an existing peer.
        let state = self.fanout.state.lock();
        if state.subscribers.values().any(|subscriber| {
            subscriber.session_id != session_id && subscriber.active.load(Ordering::Acquire)
        }) {
            return false;
        }
        let Some(subscriber) = state.subscribers.get(&session_id) else {
            return false;
        };
        subscriber.paused.store(paused, Ordering::Release);
        self.control.seek(0);
        self.update_playback(&state);
        true
    }

    pub(super) fn is_paused(&self, session_id: u64) -> bool {
        let state = self.fanout.state.lock();
        state
            .subscribers
            .get(&session_id)
            .is_some_and(|subscriber| subscriber.paused.load(Ordering::Acquire))
    }
}

impl NativeDecodeFanout {
    fn new(first: Arc<NativeSubscriber>) -> Self {
        Self {
            state: Mutex::new(FanoutState {
                subscribers: HashMap::from([(first.session_id, first.clone())]),
                latest_frame: None,
            }),
            publish_interval_ns: AtomicU64::new(first.publish_interval_ns),
            primary: first,
            subscriber_count: AtomicUsize::new(1),
            fatal_error: Mutex::new(None),
        }
    }

    fn add_subscriber(&self, subscriber: Arc<NativeSubscriber>) {
        let latest = {
            let mut state = self.state.lock();
            let inserted_new = state
                .subscribers
                .insert(subscriber.session_id, subscriber.clone())
                .is_none();
            if inserted_new {
                self.subscriber_count.fetch_add(1, Ordering::Release);
            }
            self.update_publish_interval(&state);
            state
                .latest_frame
                .as_ref()
                .and_then(|frame| clone_for_session(frame, subscriber.session_id))
        };
        if let Some(frame) = latest {
            subscriber.deliver(frame);
        }
    }

    fn remove_subscriber(&self, session_id: u64) -> bool {
        let mut state = self.state.lock();
        let removed = state.subscribers.remove(&session_id);
        if let Some(subscriber) = removed.as_ref() {
            subscriber.active.store(false, Ordering::Release);
            self.subscriber_count.fetch_sub(1, Ordering::AcqRel);
        }
        self.update_publish_interval(&state);
        removed.is_some()
    }

    fn update_publish_interval(&self, state: &FanoutState) {
        let interval = state
            .subscribers
            .values()
            .filter(|subscriber| {
                !subscriber.started.load(Ordering::Acquire)
                    || !subscriber.paused.load(Ordering::Acquire)
            })
            .map(|subscriber| subscriber.publish_interval_ns)
            .min()
            .unwrap_or_default();
        self.publish_interval_ns.store(interval, Ordering::Release);
    }

    pub(super) fn publish_interval_ns(&self) -> u64 {
        self.publish_interval_ns.load(Ordering::Acquire)
    }

    fn subscriber_count(&self) -> usize {
        self.subscriber_count.load(Ordering::Acquire)
    }

    pub(super) fn publish_frame(&self, frame: VideoFrame) {
        if self.subscriber_count.load(Ordering::Acquire) == 1
            && self.primary.active.load(Ordering::Acquire)
        {
            if self.primary.started.load(Ordering::Acquire)
                && self.primary.paused.load(Ordering::Acquire)
            {
                return;
            }
            let retired = std::mem::replace(&mut self.state.lock().latest_frame, frame.try_clone());
            drop(retired);
            let mut frame = frame;
            frame.session_id = self.primary.session_id;
            self.primary.deliver(frame);
            return;
        }
        let (single_subscriber, subscribers) = {
            let mut state = self.state.lock();
            if state.subscribers.values().all(|subscriber| {
                subscriber.started.load(Ordering::Acquire)
                    && subscriber.paused.load(Ordering::Acquire)
            }) {
                return;
            }
            // A paused peer cannot publish another frame after a hotplug join.
            // Keep one current surface, so its preroll matches existing outputs.
            state.latest_frame = frame.try_clone();
            if state.subscribers.len() == 1 {
                (state.subscribers.values().next().cloned(), Vec::new())
            } else {
                (
                    None,
                    state
                        .subscribers
                        .values()
                        .filter(|subscriber| {
                            (!subscriber.started.load(Ordering::Acquire)
                                || !subscriber.paused.load(Ordering::Acquire))
                                && subscriber.accepts_cadence(self.publish_interval_ns())
                        })
                        .cloned()
                        .collect::<Vec<_>>(),
                )
            }
        };
        if let Some(subscriber) = single_subscriber {
            let mut frame = frame;
            frame.session_id = subscriber.session_id;
            subscriber.deliver(frame);
            return;
        }
        let Some(first_subscriber) = subscribers.first() else {
            return;
        };
        let primary_index = subscribers
            .iter()
            .position(|subscriber| subscriber.session_id == frame.session_id)
            .unwrap_or(0);
        let mut deliveries = subscribers
            .iter()
            .enumerate()
            .filter(|(index, _)| *index != primary_index)
            .filter_map(|(_, subscriber)| {
                clone_for_session(&frame, subscriber.session_id)
                    .map(|frame| (subscriber.clone(), frame))
            })
            .collect::<Vec<_>>();
        let mut primary_frame = frame;
        primary_frame.session_id = subscribers[primary_index].session_id;
        deliveries.push((subscribers[primary_index].clone(), primary_frame));

        if subscribers.iter().all(|subscriber| {
            subscriber
                .mailbox
                .shares_storage_with(&first_subscriber.mailbox)
        }) {
            let deliveries = deliveries
                .into_iter()
                .map(|(subscriber, frame)| subscriber.prepare_delivery(frame))
                .collect();
            first_subscriber.mailbox.publish_frame_batch(deliveries);
            return;
        }
        for (subscriber, frame) in deliveries {
            subscriber.deliver(frame);
        }
    }

    pub(super) fn report_fatal(&self, reason: String) {
        *self.fatal_error.lock() = Some(reason.clone());
        let mut registry = SHARED_DECODERS.lock();
        registry.retain(|_, weak| {
            weak.upgrade()
                .is_some_and(|session| session.fatal_error().is_none() && !session.is_finished())
        });
        drop(registry);

        let subscribers = self
            .state
            .lock()
            .subscribers
            .values()
            .filter(|subscriber| subscriber.active.load(Ordering::Acquire))
            .cloned()
            .collect::<Vec<_>>();
        for subscriber in subscribers {
            subscriber
                .metrics
                .record_video_backend_metric(VideoBackendMetricKind::NativeDecodeError);
            let _ = subscriber.event_tx.blocking_send(PlayerEvent {
                source_id: subscriber.source_id.to_string(),
                session_id: subscriber.session_id,
                backend_kind: VideoBackendKind::Ffmpeg,
                kind: PlayerEventKind::Error,
                reason: reason.clone(),
            });
        }
    }

    pub(super) fn fatal_error(&self) -> Option<String> {
        self.fatal_error.lock().clone()
    }
}

impl NativeSubscriber {
    fn accepts_cadence(&self, shared_interval: u64) -> bool {
        let shared_interval =
            shared_interval.max(super::super::BATTERY_PUBLISH_INTERVAL_NS.load(Ordering::Relaxed));
        if self.publish_interval_ns <= shared_interval
            || !self.first_frame_sent.load(Ordering::Acquire)
        {
            return true;
        }
        let now = self
            .creation_start
            .elapsed()
            .as_nanos()
            .min(u128::from(u64::MAX)) as u64;
        // The decoder applies the battery cap once for the entire session.
        // Slower subscribers only apply their own additional cap.
        super::super::should_publish_now(&self.last_publish_ns, Some(self.publish_interval_ns), now)
    }

    fn deliver(&self, frame: VideoFrame) {
        if (self.started.load(Ordering::Acquire) && self.paused.load(Ordering::Acquire))
            || !self.active.load(Ordering::Acquire)
        {
            return;
        }
        let (source_id, frame) = self.prepare_delivery(frame);
        self.mailbox.publish_frame_key(source_id, frame);
    }

    fn prepare_delivery(&self, frame: VideoFrame) -> (Arc<str>, VideoFrame) {
        if !self.first_frame_sent.load(Ordering::Acquire)
            && self
                .first_frame_sent
                .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
        {
            if let Some(first_frame) = frame.try_clone() {
                let _ = self.first_frame_tx.try_send(first_frame);
            }
            info!(
                "[ASSET] {}: First native video frame produced in {:.3}ms",
                self.source_id,
                self.creation_start.elapsed().as_secs_f64() * 1000.0
            );
        }
        self.metrics
            .record_video_backend_metric(VideoBackendMetricKind::NativeFramePublished);
        (self.source_key.clone(), frame)
    }
}

fn clone_for_session(frame: &VideoFrame, session_id: u64) -> Option<VideoFrame> {
    let mut cloned = frame.try_clone()?;
    cloned.session_id = session_id;
    Some(cloned)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn subscriber(id: u64) -> Arc<NativeSubscriber> {
        let (first_frame_tx, _) = std::sync::mpsc::sync_channel(1);
        Arc::new(NativeSubscriber {
            source_id: Arc::new(format!("output-{id}")),
            source_key: Arc::from(format!("output-{id}")),
            session_id: id,
            mailbox: LatestFrameMailbox::new(),
            event_tx: tokio::sync::mpsc::channel(1).0,
            metrics: Arc::new(PerformanceMetrics::new()),
            first_frame_tx,
            first_frame_sent: AtomicBool::new(false),
            active: AtomicBool::new(true),
            paused: AtomicBool::new(false),
            started: AtomicBool::new(true),
            volume: AtomicU64::new(0.0f64.to_bits()),
            publish_interval_ns: 0,
            last_publish_ns: AtomicU64::new(super::super::super::NEVER_PUBLISHED_NS),
            creation_start: Instant::now(),
        })
    }

    #[test]
    fn mixed_refresh_subscribers_share_the_fastest_active_publication_interval() {
        let mut fast = subscriber(1);
        Arc::get_mut(&mut fast).unwrap().publish_interval_ns = 16_666_666;
        let mut slow = subscriber(2);
        Arc::get_mut(&mut slow).unwrap().publish_interval_ns = 41_666_666;
        let fanout = NativeDecodeFanout::new(fast.clone());
        fanout.add_subscriber(slow.clone());
        assert_eq!(fanout.publish_interval_ns(), 16_666_666);
        fast.paused.store(true, Ordering::Release);
        fanout.update_publish_interval(&fanout.state.lock());
        assert_eq!(fanout.publish_interval_ns(), 41_666_666);
        fast.paused.store(false, Ordering::Release);
        fanout.update_publish_interval(&fanout.state.lock());
        assert_eq!(fanout.publish_interval_ns(), 16_666_666);
        fanout.remove_subscriber(1);
        assert_eq!(fanout.publish_interval_ns(), 41_666_666);
    }

    #[test]
    fn peer_subscriber_detection_and_paused_queries() {
        let sub1 = subscriber(1);
        sub1.started.store(false, Ordering::Release);
        let fanout = Arc::new(NativeDecodeFanout::new(sub1));
        let session = Arc::new(SharedDecodeSession {
            key: SharedDecodeKey {
                source: "test".into(),
                group_id: 1,
                playback_window: None,
            },
            control: Arc::new(NativePlaybackControl::new()),
            fanout,
            worker: Mutex::new(None),
            stopping: AtomicBool::new(false),
            finished: Arc::new(AtomicBool::new(false)),
        });

        // Solo subscriber has no peers.
        assert!(!session.has_active_peer_subscribers(1));
        assert!(!session.is_paused(1));
        // Preparing a video permits preroll without opening audible playback.
        session.set_volume(1, 0.4);
        assert!(!session.control.is_playing());
        assert_eq!(session.control.volume(), 0.0);
        session.start(1, true);
        assert!(session.is_paused(1));
        assert!(!session.control.is_playing());
        assert_eq!(session.control.volume(), 0.0);
        session.set_paused(1, false);
        assert!(session.control.is_playing());
        assert_eq!(session.control.volume(), 0.4);
        assert!(session.restart_if_solo(1, true));
        assert_eq!(session.control.take_seek(), Some(0));
        assert!(session.is_paused(1));
        assert!(!session.control.is_playing());

        session.set_paused(1, true);
        assert!(session.is_paused(1));
        session.set_paused(1, false);
        assert!(!session.is_paused(1));

        // Add second subscriber.
        let sub2 = subscriber(2);
        session.fanout.add_subscriber(sub2);
        assert!(session.has_active_peer_subscribers(1));
        assert!(session.has_active_peer_subscribers(2));
        assert!(!session.restart_if_solo(1, true));
        assert_eq!(session.control.take_seek(), None);
        assert!(!session.is_paused(1));

        // A powered peer must keep a shared decoder running, and removing the
        // last playing subscriber must leave a suspended peer paused.
        session.set_paused(1, true);
        assert!(session.control.is_playing());
        session.set_paused(2, true);
        assert!(!session.control.is_playing());
        session.set_paused(2, false);
        assert!(session.control.is_playing());

        // Release second subscriber.
        session.release(2).unwrap();
        assert!(!session.has_active_peer_subscribers(1));
        assert!(!session.control.is_playing());
    }

    #[test]
    fn fatal_error_recorded_and_retained() {
        let sub1 = subscriber(10);
        let fanout = Arc::new(NativeDecodeFanout::new(sub1));
        let session = Arc::new(SharedDecodeSession {
            key: SharedDecodeKey {
                source: "test_err".into(),
                group_id: 10,
                playback_window: None,
            },
            control: Arc::new(NativePlaybackControl::new()),
            fanout,
            worker: Mutex::new(None),
            stopping: AtomicBool::new(false),
            finished: Arc::new(AtomicBool::new(false)),
        });

        assert!(session.fatal_error().is_none());
        session.fanout.report_fatal("codec boom".to_string());
        assert_eq!(session.fatal_error().as_deref(), Some("codec boom"));
    }
    #[test]
    fn paused_join_uses_the_latest_delivered_frame_without_advancing_peers() {
        let primary = subscriber(1);
        let fanout = NativeDecodeFanout::new(primary.clone());
        let frame = |pts| VideoFrame {
            storage: crate::video::VideoFrameStorage::from(vec![0_u8; 4]),
            width: 1,
            height: 1,
            stride: 4,
            format: crate::video::VideoFrameFormat::Rgba,
            session_id: 1,
            pts_ns: Some(pts),
            duration_ns: None,
            color: Default::default(),
            geometry: crate::video::VideoGeometry::for_dimensions(1, 1),
        };
        fanout.publish_frame(frame(0));
        fanout.publish_frame(frame(99));
        assert_eq!(
            primary.mailbox.take_frame("output-1").unwrap().pts_ns,
            Some(99)
        );
        primary.paused.store(true, Ordering::Release);
        fanout.publish_frame(frame(100)); // An in-flight decode after pause is not presented.
        let joining = subscriber(2);
        joining.started.store(false, Ordering::Release);
        fanout.add_subscriber(joining.clone());
        let preroll = joining.mailbox.take_frame("output-2").unwrap();
        assert_eq!(preroll.pts_ns, Some(99));
        assert_eq!(preroll.session_id, 2);
        assert!(primary.mailbox.take_frame("output-1").is_none());
    }
}
