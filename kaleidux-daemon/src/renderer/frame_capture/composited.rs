//! One-shot render targets for the next composed surface presentation.

use super::{
    FORMAT, FrameCopy, FrameReadback, Renderer, TransitionUniforms, capture_texture, draw_capture,
    scaled_dimensions,
};
use anyhow::Result;
use tokio::sync::oneshot;

pub(in crate::renderer) struct CompositedCapture {
    max_size: u32,
    result: oneshot::Sender<FrameReadback>,
    immediate_redraw: bool,
}

impl Renderer {
    pub(crate) fn capture_native_surface(
        &mut self,
        max_size: u32,
    ) -> Option<Result<FrameReadback>> {
        // The direct NV12 route has no composition, insets, or filters. Its
        // retained frame is the frame that was presented.
        (self.native_wayland_snapshot_frame.is_some() && self.can_present_native_wayland_surface())
            .then(|| self.capture_wallpaper_frame(max_size))
    }

    pub(crate) fn request_composited_capture(
        &mut self,
        max_size: u32,
    ) -> Result<oneshot::Receiver<FrameReadback>> {
        let features = self
            .ctx
            .adapter
            .get_texture_format_features(self.config.format);
        anyhow::ensure!(
            features
                .allowed_usages
                .contains(wgpu::TextureUsages::TEXTURE_BINDING)
                && features
                    .flags
                    .contains(wgpu::TextureFormatFeatureFlags::FILTERABLE),
            "The output format does not support composited capture"
        );
        anyhow::ensure!(
            self.composited_capture
                .as_ref()
                .is_none_or(|request| request.result.is_closed()),
            "Composited frame capture is busy"
        );
        let (result, receiver) = oneshot::channel();
        self.composited_capture = Some(CompositedCapture {
            max_size,
            result,
            immediate_redraw: true,
        });
        self.needs_redraw = true;
        Ok(receiver)
    }

    pub(in crate::renderer) fn composited_capture_target(&mut self) -> Option<wgpu::Texture> {
        if self.composited_capture.as_ref()?.result.is_closed() {
            self.composited_capture = None;
            return None;
        }
        Some(capture_texture(
            &self.ctx,
            self.config.width,
            self.config.height,
            self.config.format,
            wgpu::TextureUsages::TEXTURE_BINDING,
        ))
    }

    pub(crate) fn take_immediate_capture_redraw(&mut self) -> bool {
        self.composited_capture
            .as_mut()
            .filter(|capture| !capture.result.is_closed())
            .is_some_and(|capture| std::mem::take(&mut capture.immediate_redraw))
    }

    pub(in crate::renderer) fn submit_surface_frame(
        &mut self,
        mut encoder: wgpu::CommandEncoder,
        capture: Option<wgpu::Texture>,
        surface: &wgpu::Texture,
    ) {
        let readback = capture.and_then(|capture| {
            // Render using the native surface format and dimensions, then
            // sample this one frame for both presentation and export.
            let view = capture.create_view(&Default::default());
            let uniform = TransitionUniforms {
                progress: 0.0,
                screen_aspect: 1.0,
                prev_aspect: 1.0,
                next_aspect: 1.0,
                params: [[0.0; 4]; 7],
                layout: [0.0; 4],
                prev_crop: [0.0; 4],
                next_crop: [0.0; 4],
            };
            let group = self.capture_blit_group(&view, &uniform);
            draw_capture(
                &mut encoder,
                surface,
                &self.ctx.get_blit_pipeline(surface.format()),
                &group,
            );
            let request = self.composited_capture.take()?;
            if request.result.is_closed() {
                return None;
            }
            let srgb = surface.format().is_srgb();
            let (width, height) =
                scaled_dimensions(capture.width(), capture.height(), request.max_size);
            let texture = capture_texture(
                &self.ctx,
                width,
                height,
                if srgb {
                    FORMAT
                } else {
                    FORMAT.remove_srgb_suffix()
                },
                wgpu::TextureUsages::COPY_SRC,
            );
            draw_capture(
                &mut encoder,
                &texture,
                &self.ctx.get_blit_pipeline(texture.format()),
                &group,
            );
            let premultiplied = self.config.alpha_mode == wgpu::CompositeAlphaMode::PreMultiplied
                || (!self.has_current_texture()
                    && self.shader_wallpaper().is_none()
                    && self.config.alpha_mode != wgpu::CompositeAlphaMode::PostMultiplied);
            let pixels = FrameCopy::encode(
                &self.ctx,
                &mut encoder,
                &texture,
                premultiplied.then_some(srgb),
            );
            Some((request.result, pixels))
        });
        self.ctx.submit([encoder.finish()]);
        if let Some((result, pixels)) = readback {
            let _ = result.send(pixels.map(&self.ctx));
        }
    }
}
