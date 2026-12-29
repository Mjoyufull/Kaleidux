use tracing::error;

impl super::Renderer {
    pub(super) fn set_current_gl_external_rgba(
        &mut self,
        frame: &crate::video::GlExternalFrame,
        width: u32,
        height: u32,
    ) -> bool {
        let old_frame = self.current_external_frame.take();
        if let Err(error) = frame.prepare_for_wgpu_releasing(old_frame.as_ref()) {
            error!(
                "[MPV-GL] {}: failed to acquire shared frame for WGPU: {error:#}",
                self.name
            );
            self.current_external_frame = old_frame;
            return false;
        }
        if let Some(curr) = self.current_texture.take()
            && let Some((w, h)) = self.current_texture_size.take()
        {
            self.ctx.return_shared_texture_to_pool(curr, w, h);
        }
        self.current_texture_view = None;
        self.current_external_view = Some(frame.view());
        self.current_external_frame = Some(frame.clone());
        drop(old_frame);
        self.current_texture_size = Some((width, height));
        self.transition_bind_group = None;
        self.blit_bind_group = None;
        true
    }

    /// Upload an RGBA frame directly to the output texture (legacy fallback path).
    pub(super) fn upload_frame_rgba(
        &mut self,
        frame: &crate::video::VideoFrame,
        texture: &wgpu::Texture,
        width: u32,
        height: u32,
    ) -> bool {
        if width == 0 || height == 0 {
            return false;
        }
        match frame.storage.with_readable_bytes(|data| {
            Self::upload_plane_texture(
                &self.ctx,
                &self.name,
                texture,
                data,
                0,
                frame.stride,
                width,
                height,
                4,
                "RGBA",
            )
        }) {
            Ok(uploaded) => uploaded,
            Err(error) => {
                error!("Failed to read RGBA video buffer: {error}");
                false
            }
        }
    }
}
