//! XDG fallback for compositors without a layer-shell desktop role.

use super::WaylandBackend;
use smithay_client_toolkit::{
    compositor::CompositorState,
    delegate_xdg_shell, delegate_xdg_window,
    shell::{
        WaylandSurface,
        wlr_layer::LayerSurface,
        xdg::{
            XdgShell,
            window::{Window, WindowConfigure, WindowDecorations, WindowHandler},
        },
    },
};
use wayland_client::{
    Connection, QueueHandle,
    protocol::{wl_output::WlOutput, wl_surface::WlSurface},
};

#[derive(Clone)]
pub enum WallpaperSurface {
    Layer(LayerSurface),
    Window(Window),
}

impl WaylandSurface for WallpaperSurface {
    fn wl_surface(&self) -> &WlSurface {
        match self {
            Self::Layer(layer) => layer.wl_surface(),
            Self::Window(window) => window.wl_surface(),
        }
    }
}

pub(super) fn create(
    shell: &XdgShell,
    compositor: &CompositorState,
    output: &WlOutput,
    qh: &QueueHandle<WaylandBackend>,
    name: &str,
) -> WallpaperSurface {
    let window = shell.create_window(compositor.create_surface(qh), WindowDecorations::None, qh);
    window.set_app_id("org.kaleidux.Wallpaper");
    window.set_title(format!("Kaleidux · {name}"));
    window.set_fullscreen(Some(output));
    let region = compositor.wl_compositor().create_region(qh, ());
    window.wl_surface().set_input_region(Some(&region));
    region.destroy();
    window.commit();
    WallpaperSurface::Window(window)
}

delegate_xdg_shell!(WaylandBackend);
delegate_xdg_window!(WaylandBackend);

impl WindowHandler for WaylandBackend {
    fn request_close(&mut self, _: &Connection, _: &QueueHandle<Self>, window: &Window) {
        if let Some(name) = self.find_renderer_surface_name(window.wl_surface()) {
            self.closed_outputs.insert(name);
            self.outputs_changed = true;
        }
    }

    fn configure(
        &mut self,
        _: &Connection,
        qh: &QueueHandle<Self>,
        window: &Window,
        config: WindowConfigure,
        serial: u32,
    ) {
        let Some(name) = self.find_renderer_surface_name(window.wl_surface()) else {
            return;
        };
        let fallback = self
            .output_state
            .outputs()
            .filter_map(|output| self.output_state.info(&output))
            .find(|info| info.name.as_deref() == Some(name.as_str()))
            .and_then(|info| info.logical_size)
            .map(|(w, h)| (w.max(1) as u32, h.max(1) as u32))
            .unwrap_or((1920, 1080));
        let (width, height) = config.new_size;
        let width = width.map_or(fallback.0, |w| w.get());
        let height = height.map_or(fallback.1, |h| h.get());
        self.set_surface_opaque_region(window.wl_surface(), width, height, qh);
        self.queue_fractional_resize(&name, width, height, serial);
        tracing::debug!("[WAYLAND-WINDOW] {name}: configured {width}x{height}");
    }
}
