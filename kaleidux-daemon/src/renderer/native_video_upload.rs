//! Imports native video frames and retains their producer leases through GPU sampling.

use super::video_layout::chroma_plane_extent;
use std::ffi::c_void;
use std::sync::Arc;
use tracing::{info, warn};
use wayland_client::backend::ObjectId;

impl super::Renderer {
    pub(crate) fn try_present_native_gl_surface(
        &mut self,
        frame: &crate::video::VideoFrame,
        wayland_display: *mut c_void,
        surface_id: ObjectId,
    ) -> bool {
        let output_size = (self.config.width, self.config.height);
        if self.native_gl_surface.is_none() {
            match super::native_gl_surface::NativeGlSurfaceRenderer::new(
                wayland_display,
                surface_id,
                output_size,
            ) {
                Ok(renderer) => {
                    info!(
                        "[NATIVE-GL] {}: persistent DMA-BUF NV12 -> EGLImage -> OpenGL Wayland surface initialized",
                        self.name
                    );
                    self.native_gl_surface = Some(renderer);
                }
                Err(error) => {
                    self.native_gl_surface_failed = true;
                    warn!(
                        "[NATIVE-GL] {}: EGL steady-state path unavailable ({error:#}); retaining Vulkan single-copy composition",
                        self.name
                    );
                    return false;
                }
            }
        }
        let result = self
            .native_gl_surface
            .as_mut()
            .expect("native GL renderer initialized above")
            .present(frame, output_size);
        match result {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                self.native_gl_surface = None;
                self.native_gl_surface_failed = true;
                warn!(
                    "[NATIVE-GL] {}: DMA-BUF presentation failed ({error:#}); retaining Vulkan single-copy composition",
                    self.name
                );
                return false;
            }
        }
        if let Some(metrics) = &self.metrics {
            metrics.record_video_backend_metric(
                crate::observability::video_backend::VideoBackendMetricKind::NativeGlSurfacePresent,
            );
        }
        true
    }

    pub(crate) fn can_present_native_gl_frame(&self, frame: &crate::video::VideoFrame) -> bool {
        native_gl_surface_enabled()
            && !self.native_gl_surface_failed
            && super::native_gl_surface::supports_frame(frame)
    }

    pub(crate) fn release_native_rgb_surface(&mut self) -> bool {
        self.native_gl_surface.take().is_some()
    }

    pub(crate) fn can_present_native_wayland_surface(&self) -> bool {
        self.span_view.is_none()
            && !self.layers.requires_composition()
            && self.margin == [0; 4]
            && !self.steady_video_uses_frame_callbacks()
            && self.valid_content_type == crate::queue::ContentType::Video
            && !self.transition_active
            && !self.content_swap_pending
    }

    pub(crate) fn retain_native_wayland_snapshot(&mut self, frame: &crate::video::VideoFrame) {
        self.native_wayland_snapshot_frame = frame.try_clone();
    }

    pub(crate) fn trim_native_staging_after_direct_present(&mut self) {
        if self
            .last_native_staging_use
            .is_some_and(|last_use| last_use.elapsed() >= std::time::Duration::from_secs(1))
        {
            self.release_nv12_staging("steady native presentation");
            self.release_p010_staging("steady native presentation");
        }
    }

    /// Attribute a successful native present to the exact path that produced
    /// it. Without this the presentation ladder is unobservable: every path
    /// increments the same aggregate counter.
    pub(crate) fn record_native_present_path(
        &self,
        kind: crate::observability::video_backend::VideoBackendMetricKind,
    ) {
        if let Some(metrics) = &self.metrics {
            metrics.record_video_backend_metric(kind);
        }
    }

    pub(crate) fn record_native_wayland_surface_presented(&mut self) {
        // The native subsurface now drives steady video pacing through buffer
        // release/demand. Any callback armed on the WGPU parent for the final
        // transition frame can be occluded indefinitely by that subsurface;
        // do not retain it as renderer work or retry it every 500 ms.
        self.needs_redraw = false;
        self.frame_callback_pending = false;
        self.last_frame_request = None;
        if let Some(metrics) = &self.metrics {
            metrics.record_video_frame_presented();
            metrics.record_video_frame_present_source();
            metrics.record_video_backend_metric(
                crate::observability::video_backend::VideoBackendMetricKind::NativeWaylandSurfacePresented,
            );
        }
    }

    pub(crate) fn prepare_linear_native_wayland_frame(
        &mut self,
        frame: &crate::video::VideoFrame,
        drm_syncobj: bool,
        explicit_sync: bool,
    ) -> Option<crate::video::VideoFrame> {
        let crate::video::VideoFrameFormat::NativeDmaBufNv12 { frame: descriptor } = &frame.format
        else {
            return None;
        };
        let mut interop = match self.native_dmabuf_interop.take() {
            Some(interop) => interop,
            None => super::native_dmabuf_interop::NativeDmaBufInterop::new(&self.ctx).ok()?,
        };
        let sync_start = std::time::Instant::now();
        let copied = interop.copy_nv12_to_linear_wayland(
            &self.ctx,
            descriptor,
            frame.session_id,
            frame.storage.clone(),
            frame.width,
            frame.height,
            drm_syncobj,
            explicit_sync,
        );
        if !drm_syncobj
            && !explicit_sync
            && let Some(metrics) = &self.metrics
        {
            metrics.record_native_sync_blocked(sync_start.elapsed());
        }
        self.native_dmabuf_interop = Some(interop);
        let (descriptor, cache_hit) = match copied {
            Ok(Some(copied)) => copied,
            Ok(None) => return None,
            Err(error) => {
                self.record_native_import_failure(format!(
                    "linear Wayland bridge failed: {error:#}"
                ));
                return None;
            }
        };
        self.record_native_import(descriptor.surface_id, cache_hit, false);
        Some(crate::video::VideoFrame {
            storage: frame.storage.clone(),
            width: frame.width,
            height: frame.height,
            stride: u32::try_from(descriptor.planes[0].pitch).ok()?,
            format: crate::video::VideoFrameFormat::NativeDmaBufNv12 { frame: descriptor },
            session_id: frame.session_id,
            pts_ns: frame.pts_ns,
            duration_ns: frame.duration_ns,
            color: frame.color,
            geometry: frame.geometry,
        })
    }

    pub(super) fn sample_external_plane(&self, frame: &crate::video::VideoFrame) -> bool {
        static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        matches!(
            frame.format,
            crate::video::VideoFrameFormat::DmaBufNv12 { .. }
                | crate::video::VideoFrameFormat::NativeDmaBufNv12 { .. }
                | crate::video::VideoFrameFormat::NativeDmaBufP010 { .. }
        ) && *ENABLED.get_or_init(|| {
            std::env::var_os("KLD_VULKAN_SAMPLE_DMABUF").is_some_and(|value| value == "1")
        }) && self
            .native_dmabuf_interop
            .as_ref()
            .is_none_or(|interop| interop.can_sample())
    }

    fn sample_external_into_rgba(
        &mut self,
        frame: &crate::video::VideoFrame,
        descriptor: &crate::video::NativeDmaBufFrame,
        output: &wgpu::Texture,
    ) -> anyhow::Result<bool> {
        let uniforms = self
            .last_yuv_uniforms
            .expect("video uniforms updated before upload");
        let interop = match self.native_dmabuf_interop.as_mut() {
            Some(interop) => interop,
            None => self.native_dmabuf_interop.insert(
                super::native_dmabuf_interop::NativeDmaBufInterop::new(&self.ctx)?,
            ),
        };
        // WGPU tracks the output attachment, including any previous shader
        // reads. The raw pass keeps the same layout on entry and exit.
        let view = output.create_view(&Default::default());
        let mut encoder = self.ctx.device.create_command_encoder(&Default::default());
        drop(encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
            label: Some("Prepare imported video colour target"),
            color_attachments: &[Some(wgpu::RenderPassColorAttachment {
                view: &view,
                resolve_target: None,
                // Load lets WGPU initialize a new target once. The raw pass
                // overwrites every pixel. Discard would make the next sample
                // clear the target again and erase the raw pass.
                ops: wgpu::Operations {
                    load: wgpu::LoadOp::Load,
                    store: wgpu::StoreOp::Store,
                },
            })],
            ..Default::default()
        }));
        self.ctx.submit(std::iter::once(encoder.finish()));
        interop.sample(&self.ctx, frame, descriptor, output, uniforms)
    }

    pub(super) fn upload_frame_native_dmabuf(
        &mut self,
        video_frame: &crate::video::VideoFrame,
        output: Option<&wgpu::Texture>,
        width: u32,
        height: u32,
        descriptor: &crate::video::NativeDmaBufFrame,
        origin: super::YuvOrigin,
    ) -> bool {
        let format = native_plane_format(video_frame);
        if let Some(target) = output
            && self.sample_external_plane(video_frame)
        {
            match self.sample_external_into_rgba(video_frame, descriptor, target) {
                Ok(cache_hit) => {
                    self.active_yuv_source = None;
                    self.record_dmabuf_import(descriptor.surface_id, cache_hit, origin, true);
                    return true;
                }
                Err(error) => {
                    if let Some(interop) = self.native_dmabuf_interop.as_mut() {
                        interop.sample_rejected = true;
                    }
                    warn!(
                        "[NATIVE-SAMPLE] {}: {error:#}, using plane copies",
                        self.name
                    );
                }
            }
        }
        match self.stage_native_dmabuf(video_frame, output, width, height, descriptor) {
            Ok(cache_hit) => {
                self.record_dmabuf_import(descriptor.surface_id, cache_hit, origin, false)
            }
            Err(error) => {
                if format == super::YuvFormat::P010 {
                    if let Some(metrics) = &self.metrics {
                        metrics.record_video_backend_metric(
                            crate::observability::video_backend::VideoBackendMetricKind::NativeImportError,
                        );
                    }
                    if origin == super::YuvOrigin::DmaBuf {
                        if crate::video::report_appsink_p010_import_failure() {
                            warn!(
                                "[GST-VAAPI] {}: P010 GPU import failed ({error:#}); using CPU delivery for subsequent P010 frames",
                                self.name
                            );
                        }
                    } else if crate::video::report_native_p010_import_failure() {
                        warn!(
                            "[NATIVE-PATH] {}: P010 GPU import failed ({error:#}); using hardware transfer for subsequent P010 frames",
                            self.name
                        );
                    }
                } else {
                    self.record_dmabuf_import_failure(
                        origin,
                        format!("decoder-surface GPU copy failed: {error:#}"),
                    );
                }
                return false;
            }
        }

        if let Some(output) = output {
            self.active_yuv_source = None;
            self.render_final_yuv_to_rgba(output, format, "Native DMA-BUF Convert");
        } else {
            self.active_yuv_source = Some(super::YuvSource {
                format,
                origin,
                width,
                height,
            });
        }
        true
    }

    // This copy also serves one-shot capture. Only playback decides whether
    // an import failure should change the selected delivery path.
    pub(super) fn stage_native_dmabuf(
        &mut self,
        video_frame: &crate::video::VideoFrame,
        output: Option<&wgpu::Texture>,
        width: u32,
        height: u32,
        descriptor: &crate::video::NativeDmaBufFrame,
    ) -> anyhow::Result<bool> {
        let format = native_plane_format(video_frame);
        let staging_created = if format == super::YuvFormat::P010 {
            anyhow::ensure!(
                self.ctx
                    .device
                    .features()
                    .contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM),
                "renderer does not support normalized P010 plane textures"
            );
            self.prepare_p010_staging(width, height)
        } else {
            self.prepare_native_nv12_staging(width, height)
        };
        if staging_created || self.native_dmabuf_interop.is_none() {
            // Prime WGPU's texture tracker once. Raw Vulkan then preserves a
            // stable SHADER_READ_ONLY ↔ TRANSFER_DST layout contract.
            if let Some(output) = output {
                self.render_final_yuv_to_rgba(output, format, "Native DMA-BUF Staging Prime");
            } else {
                let prime = self.ctx.get_texture_from_pool(
                    1,
                    1,
                    wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::RENDER_ATTACHMENT,
                    self.metrics.as_deref(),
                );
                self.render_final_yuv_to_rgba(&prime, format, "Native DMA-BUF Staging Prime");
                self.ctx.return_texture_to_pool(prime, 1, 1);
            }
        }

        let (y, uv, bind_group) = if format == super::YuvFormat::P010 {
            (
                &self.p010_y_texture,
                &self.p010_uv_texture,
                &self.final_p010_bind_group,
            )
        } else {
            (
                &self.nv12_y_texture,
                &self.nv12_uv_texture,
                &self.final_nv12_bind_group,
            )
        };
        let mut interop = match self.native_dmabuf_interop.take() {
            Some(interop) => interop,
            None => super::native_dmabuf_interop::NativeDmaBufInterop::new(&self.ctx)?,
        };
        let copy_result = interop.copy_yuv_to_staging(
            &self.ctx,
            descriptor,
            video_frame.session_id,
            video_frame.storage.clone(),
            y.as_ref().expect("native luma texture created above"),
            uv.as_ref().expect("native UV texture created above"),
            bind_group
                .as_ref()
                .expect("native staging bind group exists"),
            width,
            height,
        );
        self.native_dmabuf_interop = Some(interop);
        self.last_native_staging_use = Some(std::time::Instant::now());
        copy_result
    }

    fn prepare_native_nv12_staging(&mut self, width: u32, height: u32) -> bool {
        if self.nv12_staging_size == Some((width, height)) {
            return false;
        }
        self.release_nv12_staging("native DMA-BUF dimensions changed");
        let (uv_width, uv_height) = chroma_plane_extent(width, height);
        let y_texture = self.create_native_plane_texture(
            "Native DMA-BUF Persistent Y Plane",
            width,
            height,
            wgpu::TextureFormat::R8Unorm,
        );
        let uv_texture = self.create_native_plane_texture(
            "Native DMA-BUF Persistent UV Plane",
            uv_width,
            uv_height,
            wgpu::TextureFormat::Rg8Unorm,
        );
        self.nv12_y_view = Some(y_texture.create_view(&wgpu::TextureViewDescriptor::default()));
        self.nv12_uv_view = Some(uv_texture.create_view(&wgpu::TextureViewDescriptor::default()));
        self.nv12_y_texture = Some(y_texture);
        self.nv12_uv_texture = Some(uv_texture);
        self.nv12_staging_size = Some((width, height));
        self.create_nv12_bind_groups();
        true
    }

    fn create_native_plane_texture(
        &self,
        label: &'static str,
        width: u32,
        height: u32,
        format: wgpu::TextureFormat,
    ) -> wgpu::Texture {
        self.ctx.device.create_texture(&wgpu::TextureDescriptor {
            label: Some(label),
            size: wgpu::Extent3d {
                width,
                height,
                depth_or_array_layers: 1,
            },
            mip_level_count: 1,
            sample_count: 1,
            dimension: wgpu::TextureDimension::D2,
            format,
            usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
            view_formats: &[],
        })
    }

    pub(super) fn create_nv12_bind_groups(&mut self) {
        self.native_nv12_bind_group = Some(self.ctx.device.create_bind_group(
            &wgpu::BindGroupDescriptor {
                label: Some("Native DMA-BUF NV12 Convert Bind Group"),
                layout: &self.ctx.nv12_bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: wgpu::BindingResource::TextureView(
                            self.nv12_y_view.as_ref().expect("native luma view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(
                            self.nv12_uv_view.as_ref().expect("native UV view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::Sampler(&self.sampler_linear),
                    },
                ],
            },
        ));
        self.final_nv12_bind_group = Some(Arc::new(self.ctx.device.create_bind_group(
            &wgpu::BindGroupDescriptor {
                label: Some("Native DMA-BUF NV12 Final Blit Bind Group"),
                layout: &self.ctx.native_nv12_blit_bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: self.yuv_uniform_buffer.as_entire_binding(),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(
                            self.nv12_y_view.as_ref().expect("native luma view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::TextureView(
                            self.nv12_uv_view.as_ref().expect("native UV view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 3,
                        resource: wgpu::BindingResource::Sampler(&self.sampler_linear),
                    },
                ],
            },
        )));
    }

    fn record_native_import(&self, surface_id: u64, cache_hit: bool, sampled: bool) {
        if let Some(metrics) = &self.metrics {
            metrics.record_video_backend_metric(if cache_hit {
                crate::observability::video_backend::VideoBackendMetricKind::NativeImportCacheHit
            } else {
                crate::observability::video_backend::VideoBackendMetricKind::NativeImportCacheMiss
            });
            metrics.record_video_backend_metric(if sampled {
                crate::observability::video_backend::VideoBackendMetricKind::NativeExternalSample
            } else {
                crate::observability::video_backend::VideoBackendMetricKind::NativeGpuCopy
            });
        }
        if !cache_hit {
            info!(
                "[NATIVE-IMPORT] {}: cached decoder surface={} modifier-aware Vulkan import",
                self.name, surface_id
            );
        }
    }

    fn record_dmabuf_import(
        &self,
        surface_id: u64,
        cache_hit: bool,
        origin: super::YuvOrigin,
        sampled: bool,
    ) {
        if sampled && !cache_hit {
            info!(
                "[NATIVE-SAMPLE] {}: sampled decoder surface={} directly on Vulkan",
                self.name, surface_id
            );
        }
        if origin == super::YuvOrigin::NativeDmaBuf {
            self.record_native_import(surface_id, cache_hit, sampled);
            return;
        }
        if let Some(metrics) = &self.metrics {
            use crate::observability::video_backend::VideoBackendMetricKind;
            metrics.record_video_backend_metric(if cache_hit {
                VideoBackendMetricKind::AppsinkDmaBufImportCacheHit
            } else {
                VideoBackendMetricKind::AppsinkDmaBufImportCacheMiss
            });
            metrics.record_video_backend_metric(if sampled {
                VideoBackendMetricKind::AppsinkExternalSample
            } else {
                VideoBackendMetricKind::AppsinkDmaBufGpuCopy
            });
        }
        if !cache_hit {
            info!(
                "[GST-DMABUF] {}: cached allocation surface={} modifier-aware Vulkan import",
                self.name, surface_id
            );
        }
    }

    fn record_dmabuf_import_failure(&self, origin: super::YuvOrigin, detail: String) {
        if origin == super::YuvOrigin::DmaBuf {
            if crate::video::import_caps::report_appsink_import_failure() {
                warn!(
                    "[VIDEO] {}: {detail}; restarting appsink without DMA-BUF caps",
                    self.name
                );
            }
        } else {
            self.record_native_import_failure(detail);
        }
    }

    fn record_native_import_failure(&self, detail: String) {
        if let Some(metrics) = &self.metrics {
            metrics.record_video_backend_metric(
                crate::observability::video_backend::VideoBackendMetricKind::NativeImportError,
            );
        }
        if crate::video::report_native_surface_import_failure() {
            warn!(
                "[NATIVE-PATH] {}: {detail}; degrading once to hardware-transfer for subsequent frames",
                self.name
            );
        } else {
            tracing::debug!(
                "[NATIVE-PATH] {}: surface import already disabled after an earlier failure",
                self.name
            );
        }
    }

    pub(super) fn render_nv12_to_rgba(&self, output: &wgpu::Texture, label: &'static str) {
        let output_view = output.create_view(&wgpu::TextureViewDescriptor {
            label: Some(label),
            format: Some(wgpu::TextureFormat::Rgba8UnormSrgb),
            ..Default::default()
        });
        let mut encoder = self
            .ctx
            .device
            .create_command_encoder(&wgpu::CommandEncoderDescriptor { label: Some(label) });
        {
            let mut pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
                label: Some(label),
                color_attachments: &[Some(wgpu::RenderPassColorAttachment {
                    view: &output_view,
                    resolve_target: None,
                    ops: wgpu::Operations {
                        load: wgpu::LoadOp::Clear(wgpu::Color::BLACK),
                        store: wgpu::StoreOp::Store,
                    },
                })],
                depth_stencil_attachment: None,
                timestamp_writes: None,
                occlusion_query_set: None,
            });
            pass.set_pipeline(&self.ctx.nv12_pipeline);
            pass.set_bind_group(
                0,
                self.native_nv12_bind_group
                    .as_ref()
                    .expect("native NV12 bind group exists"),
                &[],
            );
            pass.draw(0..3, 0..1);
        }
        self.ctx.submit(std::iter::once(encoder.finish()));
    }
}

fn native_plane_format(frame: &crate::video::VideoFrame) -> super::YuvFormat {
    if matches!(
        frame.format,
        crate::video::VideoFrameFormat::NativeDmaBufP010 { .. }
    ) {
        super::YuvFormat::P010
    } else {
        super::YuvFormat::Nv12
    }
}

fn native_gl_surface_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| {
        parse_native_gl_surface_enabled(std::env::var("KLD_NATIVE_GL_SURFACE").ok().as_deref())
    })
}

fn parse_native_gl_surface_enabled(value: Option<&str>) -> bool {
    value.is_some_and(|value| {
        matches!(
            value.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    })
}

#[cfg(test)]
mod native_gl_surface_tests {
    use super::parse_native_gl_surface_enabled;

    #[test]
    fn native_gl_surface_is_opt_in() {
        assert!(!parse_native_gl_surface_enabled(None));
        assert!(!parse_native_gl_surface_enabled(Some("false")));
        assert!(parse_native_gl_surface_enabled(Some("true")));
    }
}
