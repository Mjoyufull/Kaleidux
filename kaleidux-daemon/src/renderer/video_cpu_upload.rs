//! Uploads CPU planes directly from their source stride into renderer-owned textures.

use super::video_layout::chroma_plane_extent;
use std::borrow::Cow;
use tracing::error;

impl super::Renderer {
    pub(super) fn upload_plane_texture(
        ctx: &super::WgpuContext,
        renderer_name: &str,
        texture: &wgpu::Texture,
        src: &[u8],
        src_offset: usize,
        src_stride: u32,
        copy_width: u32,
        copy_height: u32,
        bytes_per_pixel: u32,
        plane_name: &str,
    ) -> bool {
        if copy_width == 0 || copy_height == 0 {
            return true;
        }

        let Some(row_bytes) = copy_width.checked_mul(bytes_per_pixel) else {
            return false;
        };
        let span = u64::from(src_stride) * u64::from(copy_height - 1) + u64::from(row_bytes);
        let range = usize::try_from(span)
            .ok()
            .and_then(|span| src_offset.checked_add(span))
            .and_then(|end| src.get(src_offset..end));
        let Some(data) = range.filter(|_| src_stride >= row_bytes) else {
            error!("[RENDERER] {renderer_name} {plane_name} plane has invalid stride or length");
            return false;
        };
        let pitched = u64::from(src_stride) * u64::from(copy_height);
        let padded_data = usize::try_from(pitched)
            .ok()
            .and_then(|len| src_offset.checked_add(len))
            .and_then(|end| src.get(src_offset..end));
        let (data, bytes_per_row) = if let Some(padded_data) = padded_data {
            (Cow::Borrowed(padded_data), src_stride)
        } else {
            // The WGPU 23 repack reads padding on the last row too. Sources
            // that omit that padding need a tight buffer to keep it in bounds.
            let mut packed = Vec::with_capacity(row_bytes as usize * copy_height as usize);
            for row in data.chunks(src_stride as usize) {
                packed.extend_from_slice(&row[..row_bytes as usize]);
            }
            (Cow::Owned(packed), row_bytes)
        };

        // Queue::write_texture packs rows into its own upload buffer when
        // necessary. The 256-byte rule applies to buffer-to-texture commands.
        ctx.write_texture(
            wgpu::ImageCopyTexture {
                texture,
                mip_level: 0,
                origin: wgpu::Origin3d::ZERO,
                aspect: wgpu::TextureAspect::All,
            },
            &data,
            wgpu::ImageDataLayout {
                offset: 0,
                bytes_per_row: Some(bytes_per_row),
                rows_per_image: Some(copy_height),
            },
            wgpu::Extent3d {
                width: copy_width,
                height: copy_height,
                depth_or_array_layers: 1,
            },
        );
        true
    }

    /// Upload an NV12 frame: write Y and UV planes to staging textures, then
    /// run the NV12→RGBA conversion render pass into the output texture.
    pub(super) fn upload_frame_nv12(
        &mut self,
        frame: &crate::video::VideoFrame,
        output: Option<&wgpu::Texture>,
        width: u32,
        height: u32,
        y_stride: u32,
        uv_offset: u32,
        uv_stride: u32,
    ) -> bool {
        let (uv_width, uv_height) = chroma_plane_extent(width, height);

        if self.nv12_staging_size != Some((width, height)) {
            self.nv12_y_view = None;
            self.nv12_uv_view = None;

            let y_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
                label: Some("NV12 Y Plane"),
                size: wgpu::Extent3d {
                    width,
                    height,
                    depth_or_array_layers: 1,
                },
                mip_level_count: 1,
                sample_count: 1,
                dimension: wgpu::TextureDimension::D2,
                format: wgpu::TextureFormat::R8Unorm,
                usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
                view_formats: &[],
            });
            let uv_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
                label: Some("NV12 UV Plane"),
                size: wgpu::Extent3d {
                    width: uv_width,
                    height: uv_height,
                    depth_or_array_layers: 1,
                },
                mip_level_count: 1,
                sample_count: 1,
                dimension: wgpu::TextureDimension::D2,
                format: wgpu::TextureFormat::Rg8Unorm,
                usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
                view_formats: &[],
            });

            self.nv12_y_view = Some(y_tex.create_view(&wgpu::TextureViewDescriptor::default()));
            self.nv12_uv_view = Some(uv_tex.create_view(&wgpu::TextureViewDescriptor::default()));
            self.nv12_y_texture = Some(y_tex);
            self.nv12_uv_texture = Some(uv_tex);
            self.nv12_staging_size = Some((width, height));
            self.create_nv12_bind_groups();
        }

        let y_tex = self.nv12_y_texture.as_ref().unwrap();
        let uv_tex = self.nv12_uv_texture.as_ref().unwrap();

        let uploaded = frame.storage.with_readable_planes(
            [(0, y_stride), (uv_offset as usize, uv_stride)],
            |[y, uv]| {
                if !Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    y_tex,
                    y.pixels,
                    y.offset,
                    y.stride,
                    width,
                    height,
                    1,
                    "NV12 Y",
                ) {
                    return false;
                }
                if !Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    uv_tex,
                    uv.pixels,
                    uv.offset,
                    uv.stride,
                    uv_width,
                    uv_height,
                    2,
                    "NV12 UV",
                ) {
                    return false;
                }
                true
            },
        );
        match uploaded {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                error!("Failed to read NV12 video buffer: {}", error);
                return false;
            }
        }
        if let Some(output) = output {
            self.active_yuv_source = None;
            self.render_nv12_to_rgba(output, "NV12 Convert Pass");
        } else {
            self.active_yuv_source = Some(super::YuvSource {
                format: super::YuvFormat::Nv12,
                origin: super::YuvOrigin::Cpu,
                width,
                height,
            });
        }
        true
    }

    /// Upload little-endian P010 into persistent 16-bit normalized textures.
    /// P010 stores each 10-bit sample in bits 15..6, so R16/RG16 normalized
    /// sampling recovers the original normalized code value without a
    /// precision-losing repack or an output-sized intermediate.
    pub(super) fn upload_frame_p010(
        &mut self,
        frame: &crate::video::VideoFrame,
        output: Option<&wgpu::Texture>,
        width: u32,
        height: u32,
        y_stride: u32,
        uv_offset: u32,
        uv_stride: u32,
    ) -> bool {
        if !self
            .ctx
            .device
            .features()
            .contains(wgpu::Features::TEXTURE_FORMAT_16BIT_NORM)
        {
            error!(
                "[VIDEO] {}: refusing P010 upload because the WGPU device lacks TEXTURE_FORMAT_16BIT_NORM",
                self.name
            );
            return false;
        }
        let (uv_width, uv_height) = chroma_plane_extent(width, height);
        self.prepare_p010_staging(width, height);

        let uploaded = frame.storage.with_readable_planes(
            [(0, y_stride), (uv_offset as usize, uv_stride)],
            |[y, uv]| {
                Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    self.p010_y_texture.as_ref().expect("P010 Y texture exists"),
                    y.pixels,
                    y.offset,
                    y.stride,
                    width,
                    height,
                    2,
                    "P010 Y",
                ) && Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    self.p010_uv_texture
                        .as_ref()
                        .expect("P010 UV texture exists"),
                    uv.pixels,
                    uv.offset,
                    uv.stride,
                    uv_width,
                    uv_height,
                    4,
                    "P010 UV",
                )
            },
        );
        match uploaded {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                error!("Failed to read P010 video buffer: {error}");
                return false;
            }
        }

        self.active_yuv_source = Some(super::YuvSource {
            format: super::YuvFormat::P010,
            origin: super::YuvOrigin::Cpu,
            width,
            height,
        });
        if let Some(output) = output {
            self.render_p010_to_rgba(output);
            self.active_yuv_source = None;
        }
        true
    }

    pub(super) fn prepare_p010_staging(&mut self, width: u32, height: u32) -> bool {
        if self.p010_staging_size == Some((width, height)) {
            return false;
        }
        self.release_p010_staging("P010 dimensions changed");
        let (uv_width, uv_height) = chroma_plane_extent(width, height);
        let y_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
            label: Some("P010 Y Plane"),
            size: wgpu::Extent3d {
                width,
                height,
                depth_or_array_layers: 1,
            },
            mip_level_count: 1,
            sample_count: 1,
            dimension: wgpu::TextureDimension::D2,
            format: wgpu::TextureFormat::R16Unorm,
            usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
            view_formats: &[],
        });
        let uv_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
            label: Some("P010 UV Plane"),
            size: wgpu::Extent3d {
                width: uv_width,
                height: uv_height,
                depth_or_array_layers: 1,
            },
            mip_level_count: 1,
            sample_count: 1,
            dimension: wgpu::TextureDimension::D2,
            format: wgpu::TextureFormat::Rg16Unorm,
            usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
            view_formats: &[],
        });
        self.p010_y_view = Some(y_tex.create_view(&wgpu::TextureViewDescriptor::default()));
        self.p010_uv_view = Some(uv_tex.create_view(&wgpu::TextureViewDescriptor::default()));
        self.p010_y_texture = Some(y_tex);
        self.p010_uv_texture = Some(uv_tex);
        self.p010_staging_size = Some((width, height));
        self.create_p010_final_bind_group();
        true
    }

    fn create_p010_final_bind_group(&mut self) {
        self.final_p010_bind_group = Some(std::sync::Arc::new(self.ctx.device.create_bind_group(
            &wgpu::BindGroupDescriptor {
                label: Some("P010 Final Blit Bind Group"),
                layout: &self.ctx.native_nv12_blit_bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: self.yuv_uniform_buffer.as_entire_binding(),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(
                            self.p010_y_view.as_ref().expect("P010 Y view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::TextureView(
                            self.p010_uv_view.as_ref().expect("P010 UV view exists"),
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

    pub(super) fn render_p010_to_rgba(&self, output: &wgpu::Texture) {
        let view = output.create_view(&wgpu::TextureViewDescriptor {
            label: Some("P010 transition snapshot"),
            format: Some(wgpu::TextureFormat::Rgba8UnormSrgb),
            ..Default::default()
        });
        let pipeline = self
            .ctx
            .get_native_nv12_blit_pipeline(wgpu::TextureFormat::Rgba8UnormSrgb);
        let mut encoder = self
            .ctx
            .device
            .create_command_encoder(&wgpu::CommandEncoderDescriptor {
                label: Some("P010 transition snapshot"),
            });
        {
            let mut pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
                label: Some("P010 transition snapshot"),
                color_attachments: &[Some(wgpu::RenderPassColorAttachment {
                    view: &view,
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
            pass.set_pipeline(&pipeline);
            pass.set_bind_group(
                0,
                self.final_p010_bind_group
                    .as_ref()
                    .expect("P010 final bind group exists")
                    .as_ref(),
                &[],
            );
            pass.draw(0..3, 0..1);
        }
        self.ctx.submit(std::iter::once(encoder.finish()));
    }

    /// Upload an I420 frame: write Y/U/V planes to staging textures, then
    /// run the I420→RGBA conversion render pass into the output texture.
    #[allow(clippy::too_many_arguments)]
    pub(super) fn upload_frame_i420(
        &mut self,
        frame: &crate::video::VideoFrame,
        output: Option<&wgpu::Texture>,
        width: u32,
        height: u32,
        y_stride: u32,
        u_offset: u32,
        u_stride: u32,
        v_offset: u32,
        v_stride: u32,
    ) -> bool {
        let (chroma_width, chroma_height) = chroma_plane_extent(width, height);

        if self.i420_staging_size != Some((width, height)) {
            self.i420_y_view = None;
            self.i420_u_view = None;
            self.i420_v_view = None;

            let y_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
                label: Some("I420 Y Plane"),
                size: wgpu::Extent3d {
                    width,
                    height,
                    depth_or_array_layers: 1,
                },
                mip_level_count: 1,
                sample_count: 1,
                dimension: wgpu::TextureDimension::D2,
                format: wgpu::TextureFormat::R8Unorm,
                usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
                view_formats: &[],
            });
            let u_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
                label: Some("I420 U Plane"),
                size: wgpu::Extent3d {
                    width: chroma_width,
                    height: chroma_height,
                    depth_or_array_layers: 1,
                },
                mip_level_count: 1,
                sample_count: 1,
                dimension: wgpu::TextureDimension::D2,
                format: wgpu::TextureFormat::R8Unorm,
                usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
                view_formats: &[],
            });
            let v_tex = self.ctx.device.create_texture(&wgpu::TextureDescriptor {
                label: Some("I420 V Plane"),
                size: wgpu::Extent3d {
                    width: chroma_width,
                    height: chroma_height,
                    depth_or_array_layers: 1,
                },
                mip_level_count: 1,
                sample_count: 1,
                dimension: wgpu::TextureDimension::D2,
                format: wgpu::TextureFormat::R8Unorm,
                usage: wgpu::TextureUsages::TEXTURE_BINDING | wgpu::TextureUsages::COPY_DST,
                view_formats: &[],
            });

            self.i420_y_view = Some(y_tex.create_view(&wgpu::TextureViewDescriptor::default()));
            self.i420_u_view = Some(u_tex.create_view(&wgpu::TextureViewDescriptor::default()));
            self.i420_v_view = Some(v_tex.create_view(&wgpu::TextureViewDescriptor::default()));
            self.i420_y_texture = Some(y_tex);
            self.i420_u_texture = Some(u_tex);
            self.i420_v_texture = Some(v_tex);
            self.i420_staging_size = Some((width, height));
            self.create_i420_final_bind_group();
        }

        let y_tex = self.i420_y_texture.as_ref().unwrap();
        let u_tex = self.i420_u_texture.as_ref().unwrap();
        let v_tex = self.i420_v_texture.as_ref().unwrap();

        let uploaded = frame.storage.with_readable_planes(
            [
                (0, y_stride),
                (u_offset as usize, u_stride),
                (v_offset as usize, v_stride),
            ],
            |[y, u, v]| {
                if !Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    y_tex,
                    y.pixels,
                    y.offset,
                    y.stride,
                    width,
                    height,
                    1,
                    "I420 Y",
                ) {
                    return false;
                }
                if !Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    u_tex,
                    u.pixels,
                    u.offset,
                    u.stride,
                    chroma_width,
                    chroma_height,
                    1,
                    "I420 U",
                ) {
                    return false;
                }
                if !Self::upload_plane_texture(
                    &self.ctx,
                    self.name.as_str(),
                    v_tex,
                    v.pixels,
                    v.offset,
                    v.stride,
                    chroma_width,
                    chroma_height,
                    1,
                    "I420 V",
                ) {
                    return false;
                }
                true
            },
        );
        match uploaded {
            Ok(true) => {}
            Ok(false) => return false,
            Err(error) => {
                error!("Failed to read I420 video buffer: {}", error);
                return false;
            }
        }

        if output.is_none() {
            self.active_yuv_source = Some(super::YuvSource {
                format: super::YuvFormat::I420,
                origin: super::YuvOrigin::Cpu,
                width,
                height,
            });
            return true;
        }
        self.active_yuv_source = None;
        let output_view =
            output
                .expect("checked above")
                .create_view(&wgpu::TextureViewDescriptor {
                    label: Some("I420 Convert Output View"),
                    format: Some(wgpu::TextureFormat::Rgba8UnormSrgb),
                    ..Default::default()
                });

        let bind_group = self
            .final_i420_bind_group
            .as_ref()
            .expect("I420 final binding initialized");
        let pipeline = self
            .ctx
            .get_final_i420_blit_pipeline(wgpu::TextureFormat::Rgba8UnormSrgb);

        let mut encoder = self
            .ctx
            .device
            .create_command_encoder(&wgpu::CommandEncoderDescriptor {
                label: Some("I420 Convert Encoder"),
            });
        {
            let mut pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
                label: Some("I420 Convert Pass"),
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
            pass.set_pipeline(&pipeline);
            pass.set_bind_group(0, bind_group.as_ref(), &[]);
            pass.draw(0..3, 0..1);
        }
        self.ctx.submit(std::iter::once(encoder.finish()));
        true
    }

    fn create_i420_final_bind_group(&mut self) {
        self.final_i420_bind_group = Some(std::sync::Arc::new(self.ctx.device.create_bind_group(
            &wgpu::BindGroupDescriptor {
                label: Some("I420 Final Blit Bind Group"),
                layout: &self.ctx.final_i420_blit_bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: self.yuv_uniform_buffer.as_entire_binding(),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(
                            self.i420_y_view.as_ref().expect("I420 Y view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::TextureView(
                            self.i420_u_view.as_ref().expect("I420 U view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 3,
                        resource: wgpu::BindingResource::TextureView(
                            self.i420_v_view.as_ref().expect("I420 V view exists"),
                        ),
                    },
                    wgpu::BindGroupEntry {
                        binding: 4,
                        resource: wgpu::BindingResource::Sampler(&self.sampler_linear),
                    },
                ],
            },
        )));
    }
}
