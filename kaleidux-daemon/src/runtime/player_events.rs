//! Handles decoder lifecycle events only for the matching output session.

use crate::content::sessions::{
    clear_pending_video_session_if_matches, stop_video_player_in_background,
};
use crate::main_loop::{MainLoopContext, PlayerEventMsg};
use crate::video::PlayerEventKind;
use std::time::Instant;
use tracing::{debug, error, info};

impl MainLoopContext {
    pub fn drain_player_events(
        &mut self,
        player_event_buf: Option<PlayerEventMsg>,
        loop_start: Instant,
    ) {
        let mut events = Vec::new();
        if let Some(event) = player_event_buf {
            events.push(event);
        }
        while let Ok(event) = self.player_event_rx.try_recv() {
            events.push(event);
        }

        for event in events {
            let is_pending = self
                .pending_video_switches
                .get(&event.source_id)
                .is_some_and(|pending| pending.session_id == event.session_id);
            let is_active = self
                .renderers
                .get(&event.source_id)
                .is_some_and(|renderer| renderer.active_video_session_id == event.session_id);

            if !is_pending && !is_active {
                debug!(
                    "[VIDEO] Ignoring stale player event {} session={} kind={:?} reason={}",
                    event.source_id, event.session_id, event.kind, event.reason
                );
                continue;
            }

            match event.kind {
                PlayerEventKind::FirstPresent => {
                    // Native mpv overlays bypass WGPU's transition completion
                    // callback, so this presentation starts their display timer.
                    if is_pending || self.powered_off_outputs.contains(&event.source_id) {
                        self.pending_native_presentations
                            .insert(event.source_id.clone(), event.session_id);
                    } else {
                        self.monitor_manager
                            .mark_transition_completed(&event.source_id);
                    }
                    if is_active
                        && !is_pending
                        && !self.powered_off_outputs.contains(&event.source_id)
                    {
                        self.mark_startup_output_ready(&event.source_id, loop_start);
                        self.mark_startup_output_presented(&event.source_id, loop_start);
                        self.maybe_clear_startup_present_barrier();
                    }
                }
                PlayerEventKind::Eos => {
                    debug!(
                        "[VIDEO] {} session={} reported EOS ({})",
                        event.source_id, event.session_id, event.reason
                    );
                }
                PlayerEventKind::Error
                | PlayerEventKind::FatalLifecycle
                | PlayerEventKind::ImportFailure => {
                    error!(
                        "[VIDEO] {} session={} runtime {:?}: {}",
                        event.source_id, event.session_id, event.kind, event.reason
                    );
                    self.metrics.record_error("video_runtime");
                    if is_pending {
                        self.pending_video_switches.remove(&event.source_id);
                        clear_pending_video_session_if_matches(
                            &self.pending_video_sessions,
                            &event.source_id,
                            event.session_id,
                        );
                    }

                    if is_active
                        && self
                            .video_players
                            .get(&event.source_id)
                            .is_some_and(|player| player.session_id() == event.session_id)
                        && let Some(player) = self.video_players.remove(&event.source_id)
                    {
                        stop_video_player_in_background(event.source_id.clone(), player);
                    }

                    if let Some(renderer) = self.renderers.get_mut(&event.source_id) {
                        if renderer.active_video_session_id == event.session_id {
                            renderer.abort_transition();
                            renderer.active_video_session_id = 0;
                        }
                    }

                    if !self.pending_video_switches.contains_key(&event.source_id)
                        && !(event.kind == PlayerEventKind::ImportFailure
                            && self.retry_appsink_import(&event.source_id))
                        && !self.retry_network_stream(&event.source_id, event.session_id)
                    {
                        self.handle_content_failure(&event.source_id, &event.reason, loop_start);
                    }
                }
            }
        }
    }

    pub(crate) fn retry_appsink_import(&mut self, name: &str) -> bool {
        let Some(path) = self
            .monitor_manager
            .outputs
            .get(name)
            .and_then(|output| output.current_path.clone())
        else {
            return false;
        };
        // The failed importer is already disabled. A newly constructed appsink
        // advertises CPU memory and cannot request this retry again.
        self.load_content_changes(
            std::collections::HashMap::from([(
                name.to_owned(),
                (path, crate::queue::ContentType::Video),
            )]),
            "IMPORT-RETRY",
            crate::content::switch::ContentLoadMode::Normal,
        );
        true
    }

    pub(crate) fn retry_network_stream(&mut self, name: &str, failed_session: u64) -> bool {
        if self
            .runtime_recoveries
            .get(name)
            .is_some_and(|state| state.network_retry_session == Some(failed_session))
        {
            return false;
        }
        let Some(path) = self
            .monitor_manager
            .outputs
            .get(name)
            .and_then(|output| output.current_path.as_ref())
            .filter(|path| {
                matches!(
                    crate::media_source::MediaSource::parse(&path.to_string_lossy()),
                    Ok(crate::media_source::MediaSource::Network(_))
                )
            })
            .cloned()
        else {
            return false;
        };
        info!("[VIDEO] {name}: opening network source again after session {failed_session} failed");
        self.reset_startup_output_pending(name);
        self.load_content_changes(
            std::collections::HashMap::from([(
                name.to_owned(),
                (path, crate::queue::ContentType::Video),
            )]),
            "NETWORK-RETRY",
            crate::content::switch::ContentLoadMode::NetworkRecovery,
        );
        if let Some(pending) = self.pending_video_switches.get(name) {
            self.runtime_recoveries
                .entry(name.to_owned())
                .or_default()
                .network_retry_session = Some(pending.session_id);
            true
        } else {
            false
        }
    }
}
