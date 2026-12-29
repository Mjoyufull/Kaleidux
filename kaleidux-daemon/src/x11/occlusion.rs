//! Tracks the focused fullscreen client through EWMH property notifications.

use super::X11Backend;
use x11rb::protocol::{
    Event,
    xproto::{Atom, AtomEnum, ChangeWindowAttributesAux, ConnectionExt, EventMask, Window},
};

type Rectangle = (i16, i16, u16, u16);

pub(crate) struct Fullscreen {
    active_atom: Atom,
    active: Window,
    dirty: bool,
    geometry: Option<Rectangle>,
}

impl Fullscreen {
    pub(crate) fn new(backend: &X11Backend) -> anyhow::Result<Self> {
        let active_atom = backend
            .conn
            .intern_atom(false, b"_NET_ACTIVE_WINDOW")?
            .reply()?
            .atom;
        select_events(backend, backend.root, EventMask::PROPERTY_CHANGE)?;
        Ok(Self {
            active_atom,
            active: 0,
            dirty: true,
            geometry: None,
        })
    }

    pub(crate) fn observe(&mut self, backend: &X11Backend, event: &Event) {
        self.dirty |= match event {
            Event::PropertyNotify(event) => {
                (event.window == backend.root && event.atom == self.active_atom)
                    || (event.window == self.active && event.atom == backend.atoms._net_wm_state)
            }
            Event::ConfigureNotify(event) => event.window == self.active,
            Event::DestroyNotify(event) => event.window == self.active,
            Event::UnmapNotify(event) => event.window == self.active,
            Event::MapNotify(event) => event.window == self.active,
            _ => false,
        };
    }

    pub(crate) fn refresh(&mut self, backend: &X11Backend) {
        if !std::mem::take(&mut self.dirty) {
            return;
        }
        self.geometry = match self.read(backend) {
            Ok(geometry) => geometry,
            Err(error) => {
                tracing::debug!(
                    "[X11-OCCLUSION] Focus changed while reading fullscreen state: {error}"
                );
                None
            }
        };
    }

    pub(crate) fn covers(&self, output: Rectangle) -> bool {
        self.geometry.is_some_and(|client| contains(client, output))
    }

    pub(crate) fn unsubscribe(self, backend: &X11Backend) {
        let _ = select_events(backend, backend.root, EventMask::NO_EVENT);
        if self.active != 0 {
            let _ = select_events(backend, self.active, EventMask::NO_EVENT);
        }
    }

    fn read(&mut self, backend: &X11Backend) -> anyhow::Result<Option<Rectangle>> {
        let conn = &backend.conn;
        let active = conn
            .get_property(
                false,
                backend.root,
                self.active_atom,
                AtomEnum::WINDOW,
                0,
                1,
            )?
            .reply()?
            .value32()
            .and_then(|mut values| values.next())
            .unwrap_or_default();
        let active =
            if active == backend.root || backend.windows.values().any(|&window| window == active) {
                0
            } else {
                active
            };
        if active != self.active {
            if self.active != 0 {
                let _ = select_events(backend, self.active, EventMask::NO_EVENT);
            }
            self.active = 0;
            if active != 0 {
                select_events(
                    backend,
                    active,
                    EventMask::PROPERTY_CHANGE | EventMask::STRUCTURE_NOTIFY,
                )?;
                self.active = active;
            }
        }
        if active == 0 {
            return Ok(None);
        }
        let state = conn
            .get_property(
                false,
                active,
                backend.atoms._net_wm_state,
                AtomEnum::ATOM,
                0,
                64,
            )?
            .reply()?;
        if !state.value32().is_some_and(|mut atoms| {
            atoms.any(|atom| atom == backend.atoms._net_wm_state_fullscreen)
        }) {
            return Ok(None);
        }
        let attributes = conn.get_window_attributes(active)?;
        let size = conn.get_geometry(active)?;
        let position = conn.translate_coordinates(active, backend.root, 0, 0)?;
        if attributes.reply()?.map_state != x11rb::protocol::xproto::MapState::VIEWABLE {
            return Ok(None);
        }
        let (size, position) = (size.reply()?, position.reply()?);
        Ok(Some((
            position.dst_x,
            position.dst_y,
            size.width,
            size.height,
        )))
    }
}

fn select_events(backend: &X11Backend, window: Window, mask: EventMask) -> anyhow::Result<()> {
    backend
        .conn
        .change_window_attributes(window, &ChangeWindowAttributesAux::new().event_mask(mask))?
        .check()?;
    Ok(())
}

fn contains((x, y, w, h): Rectangle, (ox, oy, ow, oh): Rectangle) -> bool {
    x <= ox
        && y <= oy
        && i32::from(x) + i32::from(w) >= i32::from(ox) + i32::from(ow)
        && i32::from(y) + i32::from(h) >= i32::from(oy) + i32::from(oh)
}

#[cfg(test)]
mod tests {
    use super::contains;

    #[test]
    fn fullscreen_only_covers_outputs_inside_the_client_bounds() {
        let client = (-900, -100, 900, 600);
        assert!(contains(client, client));
        assert!(!contains(client, (0, 0, 1920, 1080)));
        assert!(!contains(client, (-900, 0, 900, 600)));
    }
}
