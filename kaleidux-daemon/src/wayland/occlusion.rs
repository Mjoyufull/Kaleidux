//! Tracks activated fullscreen windows using the compositor's advertised output membership.

use smithay_client_toolkit::reexports::protocols_wlr::foreign_toplevel::v1::client::{
    zwlr_foreign_toplevel_handle_v1::{self, ZwlrForeignToplevelHandleV1},
    zwlr_foreign_toplevel_manager_v1::{self, ZwlrForeignToplevelManagerV1},
};
use std::collections::{HashMap, HashSet};
use wayland_client::backend::ObjectId;
use wayland_client::{Connection, Dispatch, Proxy, QueueHandle, globals::GlobalList};

#[derive(Default)]
pub(crate) struct Fullscreen {
    manager: Option<ZwlrForeignToplevelManagerV1>,
    windows: HashMap<ObjectId, Window>,
    covered: HashSet<ObjectId>,
}

#[derive(Default)]
struct Window {
    wallpaper: bool,
    outputs: HashSet<ObjectId>,
    fullscreen_and_active: bool,
    committed_outputs: HashSet<ObjectId>,
}

impl Fullscreen {
    pub(super) fn bind(globals: &GlobalList, queue: &QueueHandle<super::WaylandBackend>) -> Self {
        Self {
            manager: globals.bind(queue, 2..=3, ()).ok(),
            ..Self::default()
        }
    }

    pub(crate) fn available(&self) -> bool {
        self.manager.is_some()
    }

    pub(crate) fn covers(&self, backend: &super::WaylandBackend, name: &str) -> bool {
        !self.covered.is_empty()
            && backend.output_state.outputs().any(|output| {
                self.covered.contains(&output.id())
                    && backend
                        .output_state
                        .info(&output)
                        .is_some_and(|info| info.name.as_deref() == Some(name))
            })
    }

    fn rebuild_coverage(&mut self) {
        self.covered.clear();
        for window in self.windows.values() {
            self.covered
                .extend(window.committed_outputs.iter().cloned());
        }
    }
}

fn fullscreen_and_active(state: &[u8]) -> bool {
    use zwlr_foreign_toplevel_handle_v1::State;

    let mut active = false;
    let mut fullscreen = false;
    for bytes in state.as_chunks::<4>().0 {
        match State::try_from(u32::from_ne_bytes(*bytes)) {
            Ok(State::Activated) => active = true,
            Ok(State::Fullscreen) => fullscreen = true,
            Ok(State::Minimized) => return false,
            _ => {}
        }
    }
    active && fullscreen
}

impl Dispatch<ZwlrForeignToplevelManagerV1, ()> for super::WaylandBackend {
    fn event(
        backend: &mut Self,
        _: &ZwlrForeignToplevelManagerV1,
        event: zwlr_foreign_toplevel_manager_v1::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        match event {
            zwlr_foreign_toplevel_manager_v1::Event::Toplevel { toplevel } => {
                backend
                    .fullscreen
                    .windows
                    .insert(toplevel.id(), Window::default());
            }
            zwlr_foreign_toplevel_manager_v1::Event::Finished => {
                backend.fullscreen = Fullscreen::default();
            }
            _ => {}
        }
    }

    wayland_client::event_created_child!(super::WaylandBackend, ZwlrForeignToplevelManagerV1, [
        0 => (ZwlrForeignToplevelHandleV1, ())
    ]);
}

impl Dispatch<ZwlrForeignToplevelHandleV1, ()> for super::WaylandBackend {
    fn event(
        backend: &mut Self,
        handle: &ZwlrForeignToplevelHandleV1,
        event: zwlr_foreign_toplevel_handle_v1::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        use zwlr_foreign_toplevel_handle_v1::Event;

        if matches!(event, Event::Closed) {
            if let Some(window) = backend.fullscreen.windows.remove(&handle.id())
                && !window.committed_outputs.is_empty()
            {
                backend.fullscreen.rebuild_coverage();
            }
            handle.destroy();
            return;
        }
        let Some(window) = backend.fullscreen.windows.get_mut(&handle.id()) else {
            return;
        };
        match event {
            Event::OutputEnter { output } => {
                window.outputs.insert(output.id());
            }
            Event::OutputLeave { output } => {
                window.outputs.remove(&output.id());
            }
            Event::AppId { app_id } => window.wallpaper = app_id == "org.kaleidux.Wallpaper",
            Event::State { state } => window.fullscreen_and_active = fullscreen_and_active(&state),
            Event::Done if window.fullscreen_and_active && !window.wallpaper => {
                if window.committed_outputs != window.outputs {
                    window.committed_outputs.clone_from(&window.outputs);
                    backend.fullscreen.rebuild_coverage();
                }
            }
            Event::Done if !window.committed_outputs.is_empty() => {
                window.committed_outputs.clear();
                backend.fullscreen.rebuild_coverage();
            }
            _ => {}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use zwlr_foreign_toplevel_handle_v1::State;

    #[test]
    fn only_activated_fullscreen_toplevels_occlude_wallpapers() {
        let active_fullscreen = [State::Activated, State::Fullscreen]
            .into_iter()
            .flat_map(|state| (state as u32).to_ne_bytes())
            .collect::<Vec<_>>();
        assert!(fullscreen_and_active(&active_fullscreen));
        assert!(!fullscreen_and_active(
            &(State::Fullscreen as u32).to_ne_bytes()
        ));
        let minimized = [
            active_fullscreen,
            (State::Minimized as u32).to_ne_bytes().to_vec(),
        ]
        .concat();
        assert!(!fullscreen_and_active(&minimized));
    }
}
