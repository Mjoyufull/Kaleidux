//! Creates the helper's private offscreen OpenGL ES context.

use anyhow::{Result, bail};
use glutin::api::egl::{
    context::PossiblyCurrentContext, device::Device, display::Display, surface::Surface,
};
use glutin::config::{ConfigSurfaceTypes, ConfigTemplateBuilder};
use glutin::context::{ContextApi, ContextAttributesBuilder, Version};
use glutin::prelude::*;
use glutin::surface::{PbufferSurface, SurfaceAttributesBuilder};
use std::num::NonZeroU32;

pub(super) struct Offscreen {
    pub(super) gl: glow::Context,
    _context: PossiblyCurrentContext,
    _surface: Surface<PbufferSurface>,
    _display: Display,
}

impl Offscreen {
    pub(super) fn new(width: u32, height: u32) -> Result<Self> {
        let width = NonZeroU32::try_from(width)?;
        let height = NonZeroU32::try_from(height)?;
        let mut last_error = None;
        for device in Device::query_devices()? {
            match Self::on_device(&device, width, height) {
                Ok(context) => return Ok(context),
                Err(error) => last_error = Some(error),
            }
        }
        bail!("Cannot create an offscreen OpenGL ES context: {last_error:?}")
    }

    fn on_device(device: &Device, width: NonZeroU32, height: NonZeroU32) -> Result<Self> {
        // SAFETY: The display uses an EGL-owned device and no foreign native display.
        let display = unsafe { Display::with_device(device, None)? };
        let template = ConfigTemplateBuilder::new()
            .with_surface_type(ConfigSurfaceTypes::PBUFFER)
            .with_depth_size(24)
            .build();
        // SAFETY: The config query only addresses the display just opened above.
        let Some(config) = (unsafe { display.find_configs(template)? }).next() else {
            bail!("EGL device has no pbuffer configuration with a depth buffer");
        };
        let surface = SurfaceAttributesBuilder::<PbufferSurface>::new().build(width, height);
        let attributes = ContextAttributesBuilder::new()
            .with_context_api(ContextApi::Gles(Some(Version::new(3, 0))))
            .build(None);
        // SAFETY: Both objects use this display's config. The surface has no foreign window.
        let (surface, context) = unsafe {
            (
                display.create_pbuffer_surface(&config, &surface)?,
                display.create_context(&config, &attributes)?,
            )
        };
        let context = context.make_current(&surface)?;
        // SAFETY: Resolve GL functions from the current display on this thread.
        let gl = unsafe {
            glow::Context::from_loader_function_cstr(|name| display.get_proc_address(name).cast())
        };
        Ok(Self {
            gl,
            _context: context,
            _surface: surface,
            _display: display,
        })
    }
}
