//! Owns layer-shell roles and swapchains for independent morph groups.

use super::{WaylandBackend, raw_handle::RawHandleSurface};
use crate::main_loop::MainLoopContext;
use crate::renderer::{MorphSurfaceBounds, Renderer};
use crate::runtime::morph_input::pixel_region;
use anyhow::{Context, Result, ensure};
use kaleidux_common::{MorphPanelEdge, MorphSurface, MorphSurfaceLayer};
use smithay_client_toolkit::shell::{
    WaylandSurface,
    wlr_layer::{Anchor, KeyboardInteractivity, Layer, LayerSurface, SurfaceKind},
};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use wayland_client::{Connection, Proxy, QueueHandle, protocol::wl_surface::WlSurface};
use wayland_protocols::wp::viewporter::client::wp_viewport::WpViewport;

type SurfaceMap = HashMap<String, HashMap<String, Slot>>;

#[derive(Default)]
pub(super) struct MorphSurfaces(SurfaceMap);

struct Slot {
    spec: MorphSurface,
    bounds: MorphSurfaceBounds,
    format: wgpu::TextureFormat,
    generation: u64,
    surface: Option<IndependentSurface>,
}

struct IndependentSurface {
    swapchain: wgpu::Surface<'static>,
    viewport: Option<WpViewport>,
    role: LayerSurface,
    config: wgpu::SurfaceConfiguration,
    logical: Option<[u32; 2]>,
    input: Vec<[i32; 4]>,
    keyboard: bool,
    pending: bool,
    drawn: Option<Instant>,
    deadline: Option<Instant>,
    retry_at: Option<Instant>,
}

impl Drop for IndependentSurface {
    fn drop(&mut self) {
        if let Some(viewport) = self.viewport.take() {
            viewport.destroy();
        }
    }
}

impl MorphSurfaces {
    pub(super) fn retire(&mut self, output: &str) {
        self.0.remove(output);
    }

    fn find_mut(&mut self, surface: &WlSurface) -> Option<&mut Slot> {
        self.0
            .values_mut()
            .flat_map(HashMap::values_mut)
            .find(|slot| {
                slot.surface
                    .as_ref()
                    .is_some_and(|s| s.role.wl_surface() == surface)
            })
    }

    pub(super) fn configure(&mut self, surface: &WlSurface, (w, h): (u32, u32)) -> bool {
        let Some(slot) = self.find_mut(surface) else {
            return false;
        };
        let Some(window) = slot.surface.as_mut() else {
            return false;
        };
        let [_, _, width, height] = slot.bounds.region;
        window.logical = Some([
            if w == 0 { width as u32 } else { w },
            if h == 0 { height as u32 } else { h },
        ]);
        window.drawn = None;
        true
    }

    pub(super) fn closed(&mut self, surface: &WlSurface) -> bool {
        let Some(slot) = self.find_mut(surface) else {
            return false;
        };
        slot.surface = None;
        true
    }

    pub(super) fn frame(&mut self, surface: &WlSurface) -> bool {
        let Some(window) = self
            .find_mut(surface)
            .and_then(|slot| slot.surface.as_mut())
        else {
            return false;
        };
        window.pending = false;
        true
    }

    pub(super) fn pointer(
        &self,
        surface: &WlSurface,
        point: (f64, f64),
    ) -> Option<(&str, &str, [f32; 2])> {
        for (output, slots) in &self.0 {
            for (group, slot) in slots {
                if let Some(window) = &slot.surface
                    && window.role.wl_surface() == surface
                    && let Some([width, height]) = window.logical
                {
                    let [_, _, nominal_width, nominal_height] = slot.bounds.region;
                    let point = (
                        point.0 * f64::from(nominal_width) / f64::from(width),
                        point.1 * f64::from(nominal_height) / f64::from(height),
                    );
                    return Some((output, group, slot.bounds.point(point)));
                }
            }
        }
        None
    }

    pub(super) fn keyboard_target(&self, surface: &WlSurface) -> Option<(&str, &str)> {
        for (output, slots) in &self.0 {
            for (group, slot) in slots {
                if slot
                    .surface
                    .as_ref()
                    .is_some_and(|window| window.keyboard && window.role.wl_surface() == surface)
                {
                    return Some((output, group));
                }
            }
        }
        None
    }

    pub(super) fn deadline(&self) -> Option<Instant> {
        self.0
            .values()
            .flat_map(HashMap::values)
            .filter_map(|slot| slot.surface.as_ref()?.deadline)
            .min()
    }
}

impl WaylandBackend {
    pub(crate) fn morph_surface_deadline(&self) -> Option<Instant> {
        self.morph_surfaces.deadline()
    }

    pub(crate) fn sync_morph_surfaces(
        &mut self,
        ctx: &mut MainLoopContext,
        conn: &Connection,
        qh: &QueueHandle<Self>,
        now: Instant,
    ) -> bool {
        let mut outputs = std::mem::take(&mut self.morph_surfaces.0);
        let stale = outputs.len();
        outputs.retain(|output, _| {
            !ctx.display_power_suspended
                && !ctx.powered_off_outputs.contains(output)
                && ctx.renderers.contains_key(output)
                && self.surfaces.contains_key(output)
        });
        let mut changed = stale != outputs.len();
        for (output, renderer) in &mut ctx.renderers {
            if ctx.display_power_suspended
                || ctx.powered_off_outputs.contains(output)
                || !self.surfaces.contains_key(output)
            {
                continue;
            }
            let mut groups = renderer.morph_surfaces().peekable();
            if groups.peek().is_none() {
                changed |= outputs.remove(output).is_some();
                continue;
            }
            let logical =
                self.logical_surface_size(output, (renderer.config.width, renderer.config.height));
            if !outputs.contains_key(output) {
                outputs.insert(output.clone(), HashMap::new());
            }
            let slots = outputs.get_mut(output).expect("output map exists");
            let previous = slots.len();
            slots.retain(|group, _| renderer.has_morph_surface(group));
            changed |= previous != slots.len();
            for (group, morph) in groups {
                let bounds = MorphSurfaceBounds {
                    output: logical,
                    region: pixel_region(morph.bounds, logical),
                };
                let spec = morph.spec;
                let format = renderer.config.format;
                if slots.get(group).is_some_and(|slot| {
                    slot.spec == spec
                        && slot.bounds == bounds
                        && slot.format == format
                        && (slot.surface.is_some() || slot.generation == morph.generation)
                }) {
                    continue;
                }
                let surface =
                    match self.open_morph_surface(conn, qh, output, renderer, spec, bounds) {
                        Ok(surface) => {
                            tracing::debug!(
                                "[MORPH-SURFACE] {output}/{group} created {spec:?} at {:?}",
                                bounds.region
                            );
                            Some(surface)
                        }
                        Err(error) => {
                            tracing::warn!(
                                "[MORPH-SURFACE] {output}/{group} could not be opened: {error:#}"
                            );
                            None
                        }
                    };
                slots.insert(
                    group.to_owned(),
                    Slot {
                        spec,
                        bounds,
                        format,
                        generation: morph.generation,
                        surface,
                    },
                );
                changed = true;
            }
            for (group, slot) in slots {
                let Some(surface) = slot.surface.as_mut() else {
                    continue;
                };
                match surface.tick(&self.compositor, qh, renderer, group, slot.bounds, now) {
                    Ok(update) => changed |= update,
                    Err(error) => {
                        tracing::warn!(
                            "[MORPH-SURFACE] {output}/{group} presentation failed: {error:#}"
                        );
                        slot.surface = None;
                        changed = true;
                    }
                }
            }
        }
        self.morph_surfaces.0 = outputs;
        changed
    }

    fn open_morph_surface(
        &self,
        conn: &Connection,
        qh: &QueueHandle<Self>,
        name: &str,
        renderer: &Renderer,
        spec: MorphSurface,
        bounds: MorphSurfaceBounds,
    ) -> Result<IndependentSurface> {
        let output = self
            .output_state
            .outputs()
            .find(|output| {
                self.output_state
                    .info(output)
                    .and_then(|info| info.name)
                    .as_deref()
                    == Some(name)
            })
            .context("Wayland output disappeared")?;
        let layer = match spec.layer {
            MorphSurfaceLayer::Bottom => Layer::Bottom,
            MorphSurfaceLayer::Top => Layer::Top,
            MorphSurfaceLayer::Overlay => Layer::Overlay,
        };
        let role = self
            .layer_shell
            .as_ref()
            .context("Independent morph surfaces require layer-shell")?
            .create_layer_surface(
                qh,
                self.compositor.create_surface(qh),
                layer,
                Some("kaleidux-morph"),
                Some(&output),
            );
        let keyboard =
            spec.keyboard && matches!(role.kind(), SurfaceKind::Wlr(proxy) if proxy.version() >= 4);
        if keyboard {
            role.set_keyboard_interactivity(KeyboardInteractivity::OnDemand);
        } else if spec.keyboard {
            tracing::warn!("[MORPH-SURFACE] Keyboard focus requires layer-shell version 4");
        }
        let swapchain = renderer.ctx.instance.create_surface(RawHandleSurface {
            layer_surface: super::WallpaperSurface::Layer(role.clone()),
            display_ptr: conn.backend().display_ptr().cast(),
        })?;
        let caps = swapchain.get_capabilities(&renderer.ctx.adapter);
        ensure!(
            caps.formats.contains(&renderer.config.format),
            "Morph render format unavailable"
        );
        let alpha_mode = [
            wgpu::CompositeAlphaMode::PreMultiplied,
            wgpu::CompositeAlphaMode::Inherit,
        ]
        .into_iter()
        .find(|mode| caps.alpha_modes.contains(mode))
        .context("Transparent Wayland buffers unavailable")?;
        let viewport = self
            .viewporter
            .get()
            .ok()
            .map(|proxy| proxy.get_viewport(role.wl_surface(), qh, ()));
        let [x, y, width, height] = bounds.region;
        let (anchor, zone) = match spec.panel {
            Some(MorphPanelEdge::Top) => (Anchor::TOP | Anchor::LEFT | Anchor::RIGHT, height),
            Some(MorphPanelEdge::Bottom) => (Anchor::BOTTOM | Anchor::LEFT | Anchor::RIGHT, height),
            Some(MorphPanelEdge::Left) => (Anchor::LEFT | Anchor::TOP | Anchor::BOTTOM, width),
            Some(MorphPanelEdge::Right) => (Anchor::RIGHT | Anchor::TOP | Anchor::BOTTOM, width),
            None => (Anchor::TOP | Anchor::LEFT, -1),
        };
        role.set_exclusive_zone(zone);
        role.set_anchor(anchor);
        if spec.panel.is_none() {
            role.set_margin(y, 0, 0, x);
        }
        role.set_size(width as u32, height as u32);
        set_input(&self.compositor, qh, role.wl_surface(), &[]);
        role.commit();
        let mut config = renderer.config.clone();
        config.alpha_mode = alpha_mode;
        config.present_mode = wgpu::PresentMode::Fifo;
        config.width = 0;
        config.height = 0;
        Ok(IndependentSurface {
            swapchain,
            viewport,
            role,
            config,
            logical: None,
            input: Vec::new(),
            keyboard,
            pending: false,
            drawn: None,
            deadline: None,
            retry_at: None,
        })
    }
}

impl IndependentSurface {
    fn tick(
        &mut self,
        compositor: &smithay_client_toolkit::compositor::CompositorState,
        qh: &QueueHandle<WaylandBackend>,
        renderer: &mut Renderer,
        group: &str,
        bounds: MorphSurfaceBounds,
        now: Instant,
    ) -> Result<bool> {
        self.deadline = None;
        let Some([w, h]) = self.logical else {
            return Ok(false);
        };
        if self.pending {
            return Ok(false);
        }
        let Some(due) = renderer.morph_surface_due(group, self.drawn, now) else {
            return Ok(false);
        };
        let due = self.retry_at.map_or(due, |retry| retry.max(due));
        if now < due {
            self.deadline = Some(due);
            return Ok(false);
        }
        let size = if self.viewport.is_some() {
            [
                scale(w, renderer.config.width, bounds.output.0),
                scale(h, renderer.config.height, bounds.output.1),
            ]
        } else {
            [w, h]
        };
        let limit = renderer.ctx.device.limits().max_texture_dimension_2d;
        ensure!(
            size[0] <= limit && size[1] <= limit,
            "Morph surface exceeds GPU extent"
        );
        if size != [self.config.width, self.config.height] {
            self.config.width = size[0];
            self.config.height = size[1];
            self.swapchain.configure(&renderer.ctx.device, &self.config);
        }
        let frame = match self.swapchain.get_current_texture() {
            Ok(frame) => frame,
            Err(
                error @ (wgpu::SurfaceError::Timeout
                | wgpu::SurfaceError::Lost
                | wgpu::SurfaceError::Outdated),
            ) => {
                if error != wgpu::SurfaceError::Timeout {
                    self.config.width = 0;
                }
                let retry = now + Duration::from_millis(250);
                self.retry_at = Some(retry);
                self.deadline = Some(retry);
                return Ok(false);
            }
            Err(error) => return Err(error.into()),
        };
        let input = renderer
            .morph_surface_input(group)
            .iter()
            .filter(|_| !self.keyboard)
            .map(|&rect| {
                let [x, y, rw, rh] = bounds.input_region(rect);
                let [_, _, nominal_width, nominal_height] = bounds.region;
                let scale_x = w as f64 / f64::from(nominal_width);
                let scale_y = h as f64 / f64::from(nominal_height);
                let left = (f64::from(x) * scale_x).floor() as i32;
                let top = (f64::from(y) * scale_y).floor() as i32;
                [
                    left,
                    top,
                    (f64::from(x + rw) * scale_x).ceil() as i32 - left,
                    (f64::from(y + rh) * scale_y).ceil() as i32 - top,
                ]
            })
            .chain(self.keyboard.then_some([0, 0, w as i32, h as i32]));
        let wl = self.role.wl_surface();
        if !input.clone().eq(self.input.iter().copied()) {
            self.input = input.collect();
            set_input(compositor, qh, wl, &self.input);
        }
        if let Some(viewport) = &self.viewport {
            viewport.set_destination(w as i32, h as i32);
        }
        let view = frame.texture.create_view(&Default::default());
        renderer.render_morph_surface(group, &view, bounds, size, now);
        wl.frame(qh, wl.clone());
        frame.present();
        self.drawn = Some(now);
        self.pending = true;
        self.retry_at = None;
        Ok(true)
    }
}

fn set_input(
    compositor: &smithay_client_toolkit::compositor::CompositorState,
    qh: &QueueHandle<WaylandBackend>,
    surface: &WlSurface,
    rectangles: &[[i32; 4]],
) {
    let region = compositor.wl_compositor().create_region(qh, ());
    for &[x, y, w, h] in rectangles {
        region.add(x, y, w, h);
    }
    surface.set_input_region(Some(&region));
    region.destroy();
}

fn scale(logical: u32, physical_output: u32, logical_output: u32) -> u32 {
    ((u64::from(logical) * u64::from(physical_output)).div_ceil(u64::from(logical_output))) as u32
}
