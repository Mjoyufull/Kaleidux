//! Publishes keys delivered by the compositor to a focused morph surface.

use super::WaylandBackend;
use kaleidux_common::{MorphEvent, MorphGesture, MorphKey};
use smithay_client_toolkit::seat::SeatState;
use smithay_client_toolkit::seat::keyboard::Keysym;
use smithay_client_toolkit::seat::keyboard::{KeyEvent, KeyboardHandler, Modifiers, RawModifiers};
use std::collections::HashMap;
use wayland_client::protocol::{wl_keyboard::WlKeyboard, wl_seat::WlSeat, wl_surface::WlSurface};
use wayland_client::{Connection, Proxy, QueueHandle};

#[derive(Default)]
pub(super) struct MorphKeyboard {
    seats: HashMap<WlSeat, Keyboard>,
    events: Vec<MorphEvent>,
}

struct Keyboard {
    proxy: WlKeyboard,
    focused: Option<WlSurface>,
    modifiers: Modifiers,
}

impl MorphKeyboard {
    pub(super) fn register(
        &mut self,
        seats: &mut SeatState,
        seat: &WlSeat,
        qh: &QueueHandle<WaylandBackend>,
    ) {
        if !self.seats.contains_key(seat)
            && let Ok(proxy) = seats.get_keyboard(qh, seat, None)
        {
            self.seats.insert(
                seat.clone(),
                Keyboard {
                    proxy,
                    focused: None,
                    modifiers: Modifiers::default(),
                },
            );
        }
    }

    pub(super) fn remove(&mut self, seat: &WlSeat) {
        if let Some(keyboard) = self.seats.remove(seat)
            && keyboard.proxy.version() >= 3
        {
            keyboard.proxy.release();
        }
    }

    fn keyboard_mut(&mut self, keyboard: &WlKeyboard) -> Option<&mut Keyboard> {
        self.seats
            .values_mut()
            .find(|state| state.proxy == *keyboard)
    }
}

impl WaylandBackend {
    pub(crate) fn dispatch_morph_keys(&mut self, ctx: &crate::main_loop::MainLoopContext) {
        for event in self.morph_keyboard.events.drain(..) {
            if !ctx.powered_off_outputs.contains(&event.output)
                && !ctx.display_power_suspended
                && ctx.morph_events.receiver_count() != 0
            {
                let _ = ctx.morph_events.send(event);
            }
        }
    }

    fn queue_morph_key(&mut self, keyboard: &WlKeyboard, event: KeyEvent, gesture: MorphGesture) {
        let Some(keyboard) = self.morph_keyboard.keyboard_mut(keyboard) else {
            return;
        };
        let Some((output, group)) = keyboard
            .focused
            .as_ref()
            .and_then(|surface| self.morph_surfaces.keyboard_target(surface))
        else {
            return;
        };
        let Modifiers {
            ctrl,
            alt,
            shift,
            logo,
            ..
        } = keyboard.modifiers;
        if self.morph_keyboard.events.len() >= 64 {
            return;
        }
        self.morph_keyboard.events.push(MorphEvent {
            output: output.to_owned(),
            group: Some(group.to_owned()),
            action: "key".into(),
            gesture,
            position: [0.0; 2],
            key: Some(MorphKey {
                symbol: event.keysym.raw(),
                code: event.raw_code,
                ctrl,
                alt,
                shift,
                logo,
            }),
        });
    }
}

impl KeyboardHandler for WaylandBackend {
    fn enter(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        keyboard: &WlKeyboard,
        surface: &WlSurface,
        _: u32,
        _: &[u32],
        _: &[Keysym],
    ) {
        let focused = self.morph_surfaces.keyboard_target(surface).is_some();
        if let Some(keyboard) = self.morph_keyboard.keyboard_mut(keyboard) {
            keyboard.focused = focused.then(|| surface.clone());
        }
    }

    fn leave(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        keyboard: &WlKeyboard,
        _: &WlSurface,
        _: u32,
    ) {
        if let Some(keyboard) = self.morph_keyboard.keyboard_mut(keyboard) {
            keyboard.focused = None;
        }
    }

    fn press_key(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        keyboard: &WlKeyboard,
        _: u32,
        event: KeyEvent,
    ) {
        self.queue_morph_key(keyboard, event, MorphGesture::KeyPress);
    }

    fn repeat_key(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &WlKeyboard,
        _: u32,
        _: KeyEvent,
    ) {
    }

    fn release_key(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        keyboard: &WlKeyboard,
        _: u32,
        event: KeyEvent,
    ) {
        self.queue_morph_key(keyboard, event, MorphGesture::KeyRelease);
    }

    fn update_modifiers(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        keyboard: &WlKeyboard,
        _: u32,
        modifiers: Modifiers,
        _: RawModifiers,
        _: u32,
    ) {
        if let Some(keyboard) = self.morph_keyboard.keyboard_mut(keyboard) {
            keyboard.modifiers = modifiers;
        }
    }
}

smithay_client_toolkit::delegate_keyboard!(WaylandBackend);
