//! Renders one morph group into the transparent target owned by its Wayland surface.

use super::{CursorMotion, begin_pass, draw, layer_frame, local_date, set_rectangle};
use crate::renderer::Renderer;
use crate::runtime::morph_input::pixel_region;
use kaleidux_common::MorphSurface;
use std::time::{Duration, Instant};

pub(crate) struct SurfaceMorph {
    pub(crate) spec: MorphSurface,
    pub(crate) bounds: [f32; 4],
    pub(crate) dirty: bool,
    pub(crate) generation: u64,
    last_inputs: Option<u64>,
    pointer: Option<[f32; 4]>,
    cursor: CursorMotion,
}

impl SurfaceMorph {
    pub(super) fn new(spec: MorphSurface, rectangles: &[Option<[f32; 4]>]) -> Self {
        Self {
            spec,
            bounds: surface_bounds(rectangles.iter().copied()),
            dirty: true,
            generation: rand::random(),
            last_inputs: None,
            pointer: None,
            cursor: CursorMotion::default(),
        }
    }
}

pub(crate) fn surface_bounds(rectangles: impl Iterator<Item = Option<[f32; 4]>>) -> [f32; 4] {
    let mut min = [1.0_f32; 2];
    let mut max = [0.0_f32; 2];
    for rect in rectangles {
        let [x, y, width, height] = rect.unwrap_or([0.0, 0.0, 1.0, 1.0]);
        min = [min[0].min(x), min[1].min(y)];
        max = [max[0].max(x + width), max[1].max(y + height)];
    }
    [min[0], min[1], max[0] - min[0], max[1] - min[1]]
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) struct MorphSurfaceBounds {
    pub(crate) output: (u32, u32),
    pub(crate) region: [i32; 4],
}

impl MorphSurfaceBounds {
    pub(crate) fn point(self, (x, y): (f64, f64)) -> [f32; 2] {
        [
            (self.region[0] as f32 + x as f32) / self.output.0 as f32,
            (self.region[1] as f32 + y as f32) / self.output.1 as f32,
        ]
    }

    pub(crate) fn input_region(self, rect: [f32; 4]) -> [i32; 4] {
        let [left, top, width, height] = pixel_region(rect, self.output);
        [left - self.region[0], top - self.region[1], width, height]
    }

    fn local_rect(self, rect: [f32; 4]) -> [f32; 4] {
        let [x, y, w, h] = self.input_region(rect);
        let width = self.region[2] as f32;
        let height = self.region[3] as f32;
        [
            x as f32 / width,
            y as f32 / height,
            w as f32 / width,
            h as f32 / height,
        ]
    }
}

impl Renderer {
    pub(crate) fn has_morph_surface(&self, group: &str) -> bool {
        self.morph_surfaces().any(|(name, _)| name == group)
    }

    pub(crate) fn morph_surfaces(&self) -> impl Iterator<Item = (&str, &SurfaceMorph)> {
        self.layers
            .morph_groups
            .iter()
            .filter_map(|((_, name), stack)| Some((name.as_str(), stack.surface.as_ref()?)))
    }

    pub(crate) fn morph_surface_input(&self, group: &str) -> &[[f32; 4]] {
        self.layers
            .morph_groups
            .iter()
            .find_map(|((_, name), stack)| {
                (name == group && stack.surface.is_some())
                    .then_some(stack.pointer_regions.as_slice())
            })
            .unwrap_or_default()
    }

    pub(crate) fn morph_surface_due(
        &self,
        group: &str,
        last: Option<Instant>,
        now: Instant,
    ) -> Option<Instant> {
        let (_, stack) = self
            .layers
            .morph_groups
            .iter()
            .find(|((_, name), _)| name == group)?;
        let surface = stack.surface.as_ref()?;
        if last.is_none()
            || surface.dirty
            || surface.last_inputs != Some(self.layers.surface_inputs)
        {
            return Some(now);
        }
        if self.layers.paused_at.is_some() {
            return None;
        }
        let interval = if stack.uses_cursor && surface.cursor.pending() {
            Duration::ZERO
        } else {
            stack.frame_interval()?
        };
        last.map(|last| last + interval)
    }

    pub(crate) fn apply_morph_surface_pointer(
        &mut self,
        group: &str,
        pointer: [f32; 4],
        active: bool,
    ) {
        let Some(surface) = self
            .layers
            .morph_groups
            .iter_mut()
            .find_map(|((_, name), stack)| {
                (name == group).then_some(stack.surface.as_mut()).flatten()
            })
        else {
            return;
        };
        let next = active.then_some(pointer);
        let changed = surface.cursor.set(pointer, active);
        surface.dirty |= surface.pointer != next || changed;
        surface.pointer = next;
    }

    pub(crate) fn render_morph_surface(
        &mut self,
        group: &str,
        target: &wgpu::TextureView,
        bounds: MorphSurfaceBounds,
        size: [u32; 2],
        now: Instant,
    ) {
        let (_, stack) = self
            .layers
            .morph_groups
            .iter_mut()
            .find(|((_, name), _)| name == group)
            .expect("Wayland reconciles morph surfaces before drawing");
        let surface = stack
            .surface
            .as_mut()
            .expect("group has a separate surface");
        let mut signals = self.layers.signals;
        if let Some(pointer) = surface.pointer {
            signals.pointer = pointer;
        }
        let animation_time = self.layers.paused_at.unwrap_or(now);
        if stack.uses_cursor {
            if self.layers.paused_at.is_none() {
                surface.cursor.set(
                    signals.pointer,
                    surface.pointer.is_some() || self.layers.cursor.active(),
                );
            }
            signals.cursor = surface.cursor.update(animation_time);
        }
        if stack.uses_date {
            signals.date = self.layers.date_override.unwrap_or_else(local_date);
        }
        surface.dirty = false;
        surface.last_inputs = Some(self.layers.surface_inputs);
        let hidden = stack.entry_hidden(now, self.layers.paused_at.is_some());
        let mut frame = layer_frame(
            [self.config.width, self.config.height],
            stack,
            animation_time,
            1.0,
            signals,
        );
        frame.timing[3] = hidden;
        stack.write_frame(&self.ctx, frame);
        let mut encoder = self
            .ctx
            .device
            .create_command_encoder(&wgpu::CommandEncoderDescriptor {
                label: Some("Independent morph frame"),
            });
        {
            let mut pass = begin_pass(
                &mut encoder,
                target,
                wgpu::LoadOp::Clear(wgpu::Color::TRANSPARENT),
            );
            for (index, pipeline) in stack.pipelines.iter().enumerate() {
                let rect = stack.rectangles[index]
                    .map_or([0.0, 0.0, 1.0, 1.0], |rect| bounds.local_rect(rect));
                set_rectangle(&mut pass, size, rect);
                draw(&mut pass, pipeline, &stack.morph_bindings[index]);
            }
        }
        self.ctx.submit([encoder.finish()]);
    }
}
