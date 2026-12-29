use std::os::fd::AsFd;
use std::os::unix::net::UnixStream;

use anyhow::{Context, Result};
use rustix::event::{PollFd, PollFlags, poll};
use signal_hook::consts::{SIGINT, SIGTERM};
use smithay_client_toolkit::{
    compositor::{CompositorHandler, CompositorState, Region},
    delegate_compositor, delegate_layer, delegate_output, delegate_registry, delegate_shm,
    output::{OutputHandler, OutputState},
    registry::{ProvidesRegistryState, RegistryState},
    registry_handlers,
    shell::{
        WaylandSurface,
        wlr_layer::{
            Anchor, Layer, LayerShell, LayerShellHandler, LayerSurface, LayerSurfaceConfigure,
        },
    },
    shm::{Shm, ShmHandler},
};
use wayland_client::{
    Connection, Dispatch, Proxy, QueueHandle, delegate_noop,
    globals::registry_queue_init,
    protocol::{wl_buffer, wl_output, wl_shm, wl_shm_pool, wl_surface},
};
use wayland_protocols::wp::{
    fractional_scale::v1::client::{
        wp_fractional_scale_manager_v1::WpFractionalScaleManagerV1,
        wp_fractional_scale_v1::{self, WpFractionalScaleV1},
    },
    viewporter::client::{wp_viewport::WpViewport, wp_viewporter::WpViewporter},
};

use crate::{Args, image_buffer};

pub(crate) fn run(args: Args) -> Result<()> {
    let connection = Connection::connect_to_env().context("Connecting to Wayland")?;
    let (globals, mut queue) = registry_queue_init(&connection)?;
    let handle = queue.handle();
    let compositor = CompositorState::bind(&globals, &handle).context("Binding wl_compositor")?;
    let input = Region::new(&compositor)?;
    let mut state = Still {
        compositor,
        input,
        shell: LayerShell::bind(&globals, &handle).context("Binding Wayland layer-shell")?,
        shm: Shm::bind(&globals, &handle).context("Binding Wayland shared memory")?,
        outputs: OutputState::new(&globals, &handle),
        registry: RegistryState::new(&globals),
        fractional: globals
            .bind::<WpViewporter, _, _>(&handle, 1..=1, ())
            .ok()
            .zip(
                globals
                    .bind::<WpFractionalScaleManagerV1, _, _>(&handle, 1..=1, ())
                    .ok(),
            ),
        wallpapers: Vec::new(),
        args,
    };
    let (shutdown, wake) = UnixStream::pair()?;
    signal_hook::low_level::pipe::register(SIGTERM, wake.try_clone()?)?;
    signal_hook::low_level::pipe::register(SIGINT, wake)?;
    loop {
        queue.dispatch_pending(&mut state)?;
        state.paint_changed(&handle)?;
        queue.flush()?;
        let Some(read) = queue.prepare_read() else {
            continue;
        };
        let mut fds = [
            PollFd::new(&connection, PollFlags::IN),
            PollFd::new(&shutdown, PollFlags::IN),
        ];
        match poll(&mut fds, None) {
            Err(rustix::io::Errno::INTR) => continue,
            result => result?,
        };
        if !fds[1].revents().is_empty() {
            drop(read);
            break;
        }
        read.read()?;
    }
    // Unmap all overlays before destroying their roles. The compositor can
    // repaint the underlying daemon while the shared buffers are still valid.
    for wallpaper in &state.wallpapers {
        let surface = wallpaper.layer.wl_surface();
        surface.attach(None, 0, 0);
        surface.commit();
    }
    queue.roundtrip(&mut state)?;
    state.wallpapers.clear();
    queue.flush()?;
    Ok(())
}

struct Still {
    compositor: CompositorState,
    input: Region,
    shell: LayerShell,
    shm: Shm,
    outputs: OutputState,
    registry: RegistryState,
    fractional: Option<(WpViewporter, WpFractionalScaleManagerV1)>,
    wallpapers: Vec<Wallpaper>,
    args: Args,
}

struct Wallpaper {
    fractional: Option<FractionalSurface>,
    layer: LayerSurface,
    output: wl_output::WlOutput,
    size: Option<(u32, u32)>,
    scale: u32,
    painted: Option<((u32, u32), u32)>,
}

struct FractionalSurface {
    viewport: WpViewport,
    scale_object: WpFractionalScaleV1,
    preferred: Option<u32>,
}

impl Drop for FractionalSurface {
    fn drop(&mut self) {
        self.scale_object.destroy();
        self.viewport.destroy();
    }
}

impl Still {
    fn add_output(&mut self, handle: &QueueHandle<Self>, output: wl_output::WlOutput) {
        let Some(info) = self.outputs.info(&output) else {
            return;
        };
        if self
            .wallpapers
            .iter()
            .any(|wallpaper| wallpaper.output == output)
            || (!self.args.output.is_empty()
                && !info
                    .name
                    .as_ref()
                    .is_some_and(|name| self.args.output.contains(name)))
        {
            return;
        }
        let surface = self.compositor.create_surface(handle);
        surface.set_input_region(Some(self.input.wl_region()));
        let fractional = self
            .fractional
            .as_ref()
            .map(|(viewporter, manager)| FractionalSurface {
                viewport: viewporter.get_viewport(&surface, handle, ()),
                scale_object: manager.get_fractional_scale(&surface, handle, ()),
                preferred: None,
            });
        let scale = if surface.version() >= 3 {
            info.scale_factor.max(1) as u32
        } else {
            1
        };
        let layer = self.shell.create_layer_surface(
            handle,
            surface,
            Layer::Background,
            Some("kaleidux-still"),
            Some(&output),
        );
        layer.set_anchor(Anchor::all());
        layer.set_size(0, 0);
        layer.set_exclusive_zone(-1);
        layer.commit();
        self.wallpapers.push(Wallpaper {
            fractional,
            layer,
            output,
            size: None,
            scale,
            painted: None,
        });
    }

    fn paint_changed(&mut self, handle: &QueueHandle<Self>) -> Result<()> {
        for wallpaper in &mut self.wallpapers {
            let Some(size) = wallpaper.size else {
                continue;
            };
            let geometry = (size, wallpaper.scale_in_120ths());
            if wallpaper.painted == Some(geometry) {
                continue;
            }
            let had_image = wallpaper.painted.replace(geometry).is_some();
            if let Err(error) = wallpaper.paint(&self.args, &self.shm, handle) {
                if !had_image {
                    return Err(error);
                }
                eprintln!("Could not resize wallpaper: {error:#}");
            }
        }
        Ok(())
    }
}

impl Wallpaper {
    fn scale_in_120ths(&self) -> u32 {
        self.fractional
            .as_ref()
            .and_then(|scale| scale.preferred)
            .unwrap_or_else(|| self.scale.saturating_mul(120))
    }

    fn paint(&self, args: &Args, shm: &Shm, handle: &QueueHandle<Still>) -> Result<()> {
        let (logical_width, logical_height) = self.size.context("Waiting for output size")?;
        let scale = u64::from(self.scale_in_120ths());
        let physical = |logical| u32::try_from((u64::from(logical) * scale + 60) / 120);
        let width = physical(logical_width)?;
        let height = physical(logical_height)?;
        let file = image_buffer::render(&args.image, width, height, args.fit)
            .with_context(|| format!("Preparing {}", args.image.display()))?;
        let stride = (width * 4) as i32;
        let pool = shm
            .wl_shm()
            .create_pool(file.as_fd(), stride * height as i32, handle, ());
        let buffer = pool.create_buffer(
            0,
            width as i32,
            height as i32,
            stride,
            wl_shm::Format::Xrgb8888,
            handle,
            (),
        );
        pool.destroy();
        let surface = self.layer.wl_surface();
        if let Some(fractional) = &self.fractional {
            fractional
                .viewport
                .set_destination(logical_width as i32, logical_height as i32);
        } else if surface.version() >= 3 {
            surface.set_buffer_scale(self.scale as i32);
        }
        surface.attach(Some(&buffer), 0, 0);
        if surface.version() >= 4 {
            surface.damage_buffer(0, 0, width as i32, height as i32);
        } else {
            surface.damage(0, 0, logical_width as i32, logical_height as i32);
        }
        surface.commit();
        // The compositor can keep reading after destroy. Each repaint uses a
        // new memfd, and nothing ever modifies the committed bytes.
        buffer.destroy();
        Ok(())
    }
}

impl CompositorHandler for Still {
    fn scale_factor_changed(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        surface: &wl_surface::WlSurface,
        scale: i32,
    ) {
        if let Some(wallpaper) = self
            .wallpapers
            .iter_mut()
            .find(|wallpaper| wallpaper.layer.wl_surface() == surface)
        {
            wallpaper.scale = if surface.version() >= 3 {
                scale.max(1) as u32
            } else {
                1
            };
        }
    }

    fn transform_changed(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &wl_surface::WlSurface,
        _: wl_output::Transform,
    ) {
    }

    fn frame(&mut self, _: &Connection, _: &QueueHandle<Self>, _: &wl_surface::WlSurface, _: u32) {}

    fn surface_enter(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &wl_surface::WlSurface,
        _: &wl_output::WlOutput,
    ) {
    }

    fn surface_leave(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        _: &wl_surface::WlSurface,
        _: &wl_output::WlOutput,
    ) {
    }
}

impl OutputHandler for Still {
    fn output_state(&mut self) -> &mut OutputState {
        &mut self.outputs
    }

    fn new_output(
        &mut self,
        _: &Connection,
        handle: &QueueHandle<Self>,
        output: wl_output::WlOutput,
    ) {
        self.add_output(handle, output);
    }

    fn update_output(
        &mut self,
        _: &Connection,
        handle: &QueueHandle<Self>,
        output: wl_output::WlOutput,
    ) {
        self.add_output(handle, output);
    }

    fn output_destroyed(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        output: wl_output::WlOutput,
    ) {
        self.wallpapers
            .retain(|wallpaper| wallpaper.output != output);
    }
}

impl LayerShellHandler for Still {
    fn closed(&mut self, _: &Connection, _: &QueueHandle<Self>, layer: &LayerSurface) {
        self.wallpapers
            .retain(|wallpaper| wallpaper.layer != *layer);
    }

    fn configure(
        &mut self,
        _: &Connection,
        _: &QueueHandle<Self>,
        layer: &LayerSurface,
        configure: LayerSurfaceConfigure,
        _: u32,
    ) {
        if let Some(wallpaper) = self
            .wallpapers
            .iter_mut()
            .find(|wallpaper| wallpaper.layer == *layer)
        {
            let (width, height) = configure.new_size;
            if width > 0 && height > 0 {
                wallpaper.size = Some((width, height));
            } else if let Some((width, height)) = self
                .outputs
                .info(&wallpaper.output)
                .and_then(|info| info.logical_size)
                && width > 0
                && height > 0
            {
                wallpaper.size = Some((width as u32, height as u32));
            }
        }
    }
}

impl ProvidesRegistryState for Still {
    fn registry(&mut self) -> &mut RegistryState {
        &mut self.registry
    }

    registry_handlers![OutputState];
}

impl ShmHandler for Still {
    fn shm_state(&mut self) -> &mut Shm {
        &mut self.shm
    }
}

delegate_compositor!(Still);
delegate_layer!(Still);
delegate_noop!(Still: ignore wl_buffer::WlBuffer);
delegate_noop!(Still: ignore wl_shm_pool::WlShmPool);
delegate_noop!(Still: WpViewport);
delegate_noop!(Still: WpViewporter);
delegate_noop!(Still: WpFractionalScaleManagerV1);
delegate_output!(Still);
delegate_registry!(Still);
delegate_shm!(Still);

impl Dispatch<WpFractionalScaleV1, ()> for Still {
    fn event(
        state: &mut Self,
        object: &WpFractionalScaleV1,
        event: wp_fractional_scale_v1::Event,
        _: &(),
        _: &Connection,
        _: &QueueHandle<Self>,
    ) {
        let wp_fractional_scale_v1::Event::PreferredScale { scale } = event else {
            return;
        };
        if let Some(fractional) = state
            .wallpapers
            .iter_mut()
            .filter_map(|wallpaper| wallpaper.fractional.as_mut())
            .find(|fractional| fractional.scale_object == *object)
        {
            fractional.preferred = Some(scale.max(1));
        }
    }
}
