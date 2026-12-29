//! Delivers compositor pointer events inside the configured input regions.

use super::WaylandBackend;
use crate::main_loop::MainLoopContext;
use crate::runtime::morph_input;
use kaleidux_common::MorphGesture;
use smithay_client_toolkit::seat::{
    Capability, SeatHandler, SeatState,
    pointer::{BTN_LEFT, BTN_RIGHT, PointerEvent, PointerEventKind, PointerHandler},
};
use smithay_client_toolkit::shell::WaylandSurface;
use std::collections::HashMap;
use wayland_client::{
    Connection, Proxy, QueueHandle,
    protocol::{wl_pointer::WlPointer, wl_seat::WlSeat},
};

type Region = [i32; 4];

#[derive(Default)]
pub(super) struct DesktopPointer {
    seats: HashMap<WlSeat, SeatPointer>,
    regions: HashMap<String, Vec<Region>>,
    positions: HashMap<InputTarget, ([f32; 4], bool)>,
    edges: Vec<(String, [f32; 4])>,
    activations: Vec<Activation>,
    love_activations: Vec<(String, bool, bool)>,
}

struct SeatPointer {
    pointer: WlPointer,
    buttons: [bool; 2],
    pressed: [Option<(InputTarget, [f32; 2])>; 2],
    love_pressed: Option<(String, u32, u32)>,
}

struct Activation {
    target: InputTarget,
    pressed: [f32; 2],
    released: [f32; 2],
    gesture: MorphGesture,
}

#[derive(Clone, PartialEq, Eq, Hash)]
struct InputTarget {
    output: String,
    group: Option<String>,
}

impl DesktopPointer {
    pub(super) fn retire(&mut self, name: &str) {
        self.regions.remove(name);
        self.positions.retain(|target, _| target.output != name);
        self.edges.retain(|(output, _)| output != name);
        self.activations
            .retain(|activation| activation.target.output != name);
        self.love_activations
            .retain(|(output, _, _)| output != name);
        for seat in self.seats.values_mut() {
            for pressed in &mut seat.pressed {
                if pressed
                    .as_ref()
                    .is_some_and(|(target, _)| target.output == name)
                {
                    *pressed = None;
                }
            }
            if seat
                .love_pressed
                .as_ref()
                .is_some_and(|(output, _, _)| output == name)
            {
                seat.love_pressed = None;
            }
        }
    }
}

impl WaylandBackend {
    pub(crate) fn sync_morph_input_regions(
        &mut self,
        ctx: &MainLoopContext,
        qh: &QueueHandle<Self>,
    ) -> bool {
        let mut changed = false;
        for (name, renderer) in &ctx.renderers {
            let full = morph_input::web_interactive(ctx, name).then_some([0.0, 0.0, 1.0, 1.0]);
            let regions = renderer.pointer_regions().chain(full);
            if self.pointer.regions.is_empty() && regions.clone().next().is_none() {
                continue;
            }
            let Some(surface) = self.surfaces.get(name) else {
                continue;
            };
            let size =
                self.logical_surface_size(name, (renderer.config.width, renderer.config.height));
            let regions = regions.map(|rect| morph_input::pixel_region(rect, size));
            let previous = self.pointer.regions.get(name);
            if regions.clone().eq(previous.into_iter().flatten().copied()) {
                continue;
            }
            let regions: Vec<_> = regions.collect();
            let region = self.compositor.wl_compositor().create_region(qh, ());
            for &[x, y, width, height] in &regions {
                region.add(x, y, width, height);
            }
            surface.wl_surface().set_input_region(Some(&region));
            region.destroy();
            surface.commit();
            self.pointer.retire(name);
            if !regions.is_empty() {
                self.pointer.regions.insert(name.clone(), regions);
            }
            changed = true;
        }
        changed
    }

    pub(crate) fn dispatch_morph_pointer(&mut self, ctx: &mut MainLoopContext) {
        for (output, secondary, held) in self.pointer.love_activations.drain(..) {
            if let Err(error) = crate::runtime::love_button::toggle(ctx, &output, secondary, held) {
                tracing::warn!("Love button failed: {error:#}");
            }
        }
        for (output, edge) in self.pointer.edges.drain(..) {
            morph_input::position(ctx, &output, edge, true);
        }
        for (target, (position, active)) in self.pointer.positions.drain() {
            if let Some(group) = target.group {
                if let Some(renderer) = ctx.renderers.get_mut(&target.output) {
                    renderer.apply_morph_surface_pointer(&group, position, active);
                }
            } else {
                morph_input::position(ctx, &target.output, position, active);
            }
        }
        for activation in self.pointer.activations.drain(..) {
            morph_input::activate(
                ctx,
                activation.target.output,
                activation.target.group,
                activation.pressed,
                activation.released,
                activation.gesture,
                false,
            );
        }
    }
}

impl SeatHandler for WaylandBackend {
    fn seat_state(&mut self) -> &mut SeatState {
        &mut self.seat_state
    }

    fn new_seat(&mut self, _: &Connection, _: &QueueHandle<Self>, _: WlSeat) {}

    fn new_capability(
        &mut self,
        _: &Connection,
        qh: &QueueHandle<Self>,
        seat: WlSeat,
        capability: Capability,
    ) {
        if capability == Capability::Keyboard {
            self.morph_keyboard
                .register(&mut self.seat_state, &seat, qh);
        }
        if capability == Capability::Pointer
            && !self.pointer.seats.contains_key(&seat)
            && let Ok(pointer) = self.seat_state.get_pointer(qh, &seat)
        {
            self.pointer.seats.insert(
                seat,
                SeatPointer {
                    pointer,
                    buttons: [false; 2],
                    pressed: Default::default(),
                    love_pressed: None,
                },
            );
        }
    }

    fn remove_capability(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        seat: WlSeat,
        capability: Capability,
    ) {
        match capability {
            Capability::Pointer => self.remove_morph_pointer(&seat),
            Capability::Keyboard => self.morph_keyboard.remove(&seat),
            _ => {}
        }
    }

    fn remove_seat(&mut self, _: &Connection, _: &QueueHandle<Self>, seat: WlSeat) {
        self.remove_morph_pointer(&seat);
        self.morph_keyboard.remove(&seat);
    }
}

impl WaylandBackend {
    fn remove_morph_pointer(&mut self, seat: &WlSeat) {
        if let Some(seat) = self.pointer.seats.remove(seat)
            && seat.pointer.version() >= 3
        {
            seat.pointer.release();
        }
    }
}

impl PointerHandler for WaylandBackend {
    fn pointer_frame(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        pointer: &WlPointer,
        events: &[PointerEvent],
    ) {
        for event in events {
            if let Some((name, inside)) = self.find_love_surface(&event.surface, event.position) {
                let name = name.to_owned();
                if let Some(seat) = self
                    .pointer
                    .seats
                    .values_mut()
                    .find(|seat| seat.pointer == *pointer)
                {
                    match event.kind {
                        PointerEventKind::Press { button, time, .. }
                            if inside && matches!(button, BTN_LEFT | BTN_RIGHT) =>
                        {
                            seat.love_pressed = Some((name, button, time))
                        }
                        PointerEventKind::Release { button, time, .. }
                            if matches!(button, BTN_LEFT | BTN_RIGHT) =>
                        {
                            if let Some((output, pressed, started)) = seat.love_pressed.take()
                                && output == name
                                && pressed == button
                                && inside
                                && self.pointer.love_activations.len() < 64
                            {
                                self.pointer.love_activations.push((
                                    name,
                                    button == BTN_RIGHT,
                                    time.wrapping_sub(started) >= 500,
                                ));
                            }
                        }
                        PointerEventKind::Leave { .. } => seat.love_pressed = None,
                        _ => {}
                    }
                }
                continue;
            }
            let (target, position) = if let Some((output, group, position)) =
                self.morph_surfaces.pointer(&event.surface, event.position)
            {
                (
                    InputTarget {
                        output: output.to_owned(),
                        group: Some(group.to_owned()),
                    },
                    position,
                )
            } else {
                let Some(output) = self.find_renderer_surface_name(&event.surface) else {
                    continue;
                };
                let (width, height) = self.logical_surface_size(&output, (0, 0));
                if width == 0 || height == 0 {
                    continue;
                }
                (
                    InputTarget {
                        output,
                        group: None,
                    },
                    [
                        event.position.0 as f32 / width as f32,
                        event.position.1 as f32 / height as f32,
                    ],
                )
            };
            let Some(seat) = self
                .pointer
                .seats
                .values_mut()
                .find(|seat| seat.pointer == *pointer)
            else {
                continue;
            };
            let was_pressed = seat.buttons;
            match event.kind {
                PointerEventKind::Press { button, .. }
                    if matches!(button, BTN_LEFT | BTN_RIGHT) =>
                {
                    let index = usize::from(button == BTN_RIGHT);
                    seat.buttons[index] = true;
                    seat.pressed[index] = Some((target.clone(), position));
                }
                PointerEventKind::Release { button, .. }
                    if matches!(button, BTN_LEFT | BTN_RIGHT) =>
                {
                    let index = usize::from(button == BTN_RIGHT);
                    seat.buttons[index] = false;
                    if let Some((origin, pressed)) = seat.pressed[index].take()
                        && origin == target
                        && self.pointer.activations.len() < 64
                    {
                        self.pointer.activations.push(Activation {
                            target: origin,
                            pressed,
                            released: position,
                            gesture: if index == 0 {
                                MorphGesture::Primary
                            } else {
                                MorphGesture::Secondary
                            },
                        });
                    }
                }
                PointerEventKind::Axis { vertical, .. } => {
                    let movement = if vertical.value120 != 0 {
                        f64::from(vertical.value120)
                    } else if vertical.discrete != 0 {
                        f64::from(vertical.discrete)
                    } else {
                        vertical.absolute
                    };
                    if movement != 0.0 && self.pointer.activations.len() < 64 {
                        self.pointer.activations.push(Activation {
                            target: target.clone(),
                            pressed: position,
                            released: position,
                            gesture: if movement < 0.0 {
                                MorphGesture::ScrollUp
                            } else {
                                MorphGesture::ScrollDown
                            },
                        });
                    }
                }
                PointerEventKind::Leave { .. } => {
                    seat.buttons = [false; 2];
                    seat.pressed = Default::default();
                    seat.love_pressed = None;
                }
                PointerEventKind::Enter { .. } | PointerEventKind::Motion { .. } => {}
                _ => continue,
            }
            let pointer = [
                position[0].clamp(0.0, 1.0),
                position[1].clamp(0.0, 1.0),
                f32::from(u8::from(seat.buttons[0])),
                f32::from(u8::from(seat.buttons[1])),
            ];
            if target.group.is_none()
                && was_pressed != seat.buttons
                && self.pointer.edges.len() < 64
            {
                self.pointer.edges.push((target.output.clone(), pointer));
            }
            let active = !matches!(event.kind, PointerEventKind::Leave { .. });
            self.pointer.positions.insert(target, (pointer, active));
        }
    }
}

smithay_client_toolkit::delegate_seat!(WaylandBackend);
smithay_client_toolkit::delegate_pointer!(WaylandBackend);
