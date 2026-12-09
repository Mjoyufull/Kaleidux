//! Captures a base frame or a one-shot render of an output's composition.

use super::{Renderer, TransitionUniforms, WgpuContext, YuvFormat};
use anyhow::{Context, Result};
use image::ImageEncoder;
use std::{sync::Arc, time::Duration};
use tokio::sync::oneshot;
use wgpu::util::DeviceExt;

const FORMAT: wgpu::TextureFormat = wgpu::TextureFormat::Rgba8UnormSrgb;
const LABEL: &str = "Wallpaper frame capture";

pub(crate) struct FrameReadback {
    context: Arc<WgpuContext>,
    pixels: FrameCopy,
    ready: oneshot::Receiver<Result<(), wgpu::BufferAsyncError>>,
}

struct FrameCopy {
    buffer: wgpu::Buffer,
    size: wgpu::Extent3d,
    row_pitch: u32,
    premultiplied_srgb: Option<bool>,
}

mod composited;
pub(super) use composited::CompositedCapture;

impl Renderer {
    pub(crate) fn capture_wallpaper_frame(&mut self, max_size: u32) -> Result<FrameReadback> {
        anyhow::ensure!(
            !self.content_is_loading() && self.configured,
            "Wallpaper is still loading"
        );
        let (width, height) = self.content_size();
        let (capture_width, capture_height) = scaled_dimensions(width, height, max_size);
        let texture = capture_texture(
            &self.ctx,
            capture_width,
            capture_height,
            FORMAT,
            wgpu::TextureUsages::COPY_SRC,
        );
        let mut encoder = self.ctx.device.create_command_encoder(&Default::default());
        if let Some(frame) = self.native_wayland_snapshot_frame.take() {
            let result = self.capture_retained_video(&frame, &texture);
            self.native_wayland_snapshot_frame = Some(frame);
            result?;
        } else {
            let (pipeline, group) = self.capture_source(width, height)?;
            draw_capture(&mut encoder, &texture, &pipeline, &group);
        }
        let pixels = FrameCopy::encode(&self.ctx, &mut encoder, &texture, None);
        self.ctx.submit([encoder.finish()]);
        Ok(pixels.map(&self.ctx))
    }

    fn capture_retained_video(
        &mut self,
        frame: &crate::video::VideoFrame,
        texture: &wgpu::Texture,
    ) -> Result<()> {
        let crate::video::VideoFrameFormat::NativeDmaBufNv12 { frame: descriptor } = &frame.format
        else {
            anyhow::bail!("Current native frame is not an NV12 DMA-BUF");
        };
        self.write_yuv_uniforms(frame.color, frame.geometry);
        self.stage_native_dmabuf_nv12(frame, Some(texture), frame.width, frame.height, descriptor)
            .context("Could not copy the current native video frame")?;
        self.render_final_yuv_to_rgba(texture, YuvFormat::Nv12, LABEL);
        Ok(())
    }

    fn capture_source(
        &self,
        width: u32,
        height: u32,
    ) -> Result<(Arc<wgpu::RenderPipeline>, Arc<wgpu::BindGroup>)> {
        if let Some(source) = self.active_yuv_source {
            let (pipeline, group) = match source.format {
                YuvFormat::Nv12 => (
                    self.ctx.get_native_nv12_blit_pipeline(FORMAT),
                    self.final_nv12_bind_group.as_ref(),
                ),
                YuvFormat::P010 => (
                    self.ctx.get_native_nv12_blit_pipeline(FORMAT),
                    self.final_p010_bind_group.as_ref(),
                ),
                YuvFormat::I420 => (
                    self.ctx.get_final_i420_blit_pipeline(FORMAT),
                    self.final_i420_bind_group.as_ref(),
                ),
            };
            return Ok((pipeline, group.context("No current YUV frame")?.clone()));
        }
        let view = self
            .current_texture_view
            .as_ref()
            .or(self.current_external_view.as_deref())
            .context("No current wallpaper frame")?;
        let uniforms = TransitionUniforms {
            progress: 1.0,
            screen_aspect: width as f32 / height as f32,
            prev_aspect: 1.0,
            next_aspect: self.current_aspect,
            params: [[0.0; 4]; 7],
            layout: self.layout_uniform(),
            prev_crop: [0.0; 4],
            next_crop: [0.0; 4],
        };
        let group = self.capture_blit_group(view, &uniforms);
        Ok((self.ctx.get_blit_pipeline(FORMAT), Arc::new(group)))
    }

    fn capture_blit_group(
        &self,
        view: &wgpu::TextureView,
        uniforms: &TransitionUniforms,
    ) -> wgpu::BindGroup {
        let uniform = self
            .ctx
            .device
            .create_buffer_init(&wgpu::util::BufferInitDescriptor {
                label: Some(LABEL),
                contents: bytemuck::bytes_of(uniforms),
                usage: wgpu::BufferUsages::UNIFORM,
            });
        self.ctx
            .device
            .create_bind_group(&wgpu::BindGroupDescriptor {
                label: Some(LABEL),
                layout: &self.ctx.blit_bind_group_layout,
                entries: &[
                    wgpu::BindGroupEntry {
                        binding: 0,
                        resource: uniform.as_entire_binding(),
                    },
                    wgpu::BindGroupEntry {
                        binding: 1,
                        resource: wgpu::BindingResource::TextureView(view),
                    },
                    wgpu::BindGroupEntry {
                        binding: 2,
                        resource: wgpu::BindingResource::Sampler(&self.sampler_linear),
                    },
                ],
            })
    }
}

impl FrameReadback {
    pub(crate) async fn png(mut self) -> Result<Vec<u8>> {
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                self.context.device.poll(wgpu::Maintain::Poll);
                tokio::select! {
                    result = &mut self.ready => return result,
                    () = tokio::time::sleep(Duration::from_millis(4)) => {}
                }
            }
        })
        .await
        .context("GPU frame capture timed out")???;
        tokio::task::spawn_blocking(move || self.encode_png()).await?
    }

    fn encode_png(self) -> Result<Vec<u8>> {
        let FrameCopy {
            buffer,
            size,
            row_pitch,
            premultiplied_srgb,
        } = self.pixels;
        let mapped = buffer.slice(..).get_mapped_range();
        let row_bytes = (size.width * 4) as usize;
        let mut rgba = if row_pitch as usize == row_bytes {
            std::borrow::Cow::Borrowed(&*mapped)
        } else {
            let mut packed = Vec::with_capacity(row_bytes * size.height as usize);
            for row in mapped.chunks_exact(row_pitch as usize) {
                packed.extend_from_slice(&row[..row_bytes]);
            }
            std::borrow::Cow::Owned(packed)
        };
        if let Some(srgb) = premultiplied_srgb
            && rgba
                .as_chunks::<4>()
                .0
                .iter()
                .any(|pixel| (1..255).contains(&pixel[3]))
        {
            unpremultiply(rgba.to_mut(), srgb);
        }
        let result = encode_rgba(&rgba, size.width, size.height);
        drop(rgba);
        drop(mapped);
        buffer.unmap();
        result
    }
}

impl FrameCopy {
    fn encode(
        ctx: &WgpuContext,
        encoder: &mut wgpu::CommandEncoder,
        texture: &wgpu::Texture,
        premultiplied_srgb: Option<bool>,
    ) -> Self {
        let size = texture.size();
        let row_pitch = (size.width * 4).next_multiple_of(wgpu::COPY_BYTES_PER_ROW_ALIGNMENT);
        let buffer = ctx.device.create_buffer(&wgpu::BufferDescriptor {
            label: Some(LABEL),
            size: u64::from(row_pitch) * u64::from(size.height),
            usage: wgpu::BufferUsages::COPY_DST | wgpu::BufferUsages::MAP_READ,
            mapped_at_creation: false,
        });
        encoder.copy_texture_to_buffer(
            texture.as_image_copy(),
            wgpu::ImageCopyBuffer {
                buffer: &buffer,
                layout: wgpu::ImageDataLayout {
                    offset: 0,
                    bytes_per_row: Some(row_pitch),
                    rows_per_image: Some(size.height),
                },
            },
            size,
        );
        Self {
            buffer,
            size,
            row_pitch,
            premultiplied_srgb,
        }
    }

    fn map(self, context: &Arc<WgpuContext>) -> FrameReadback {
        let (notify, ready) = oneshot::channel();
        self.buffer
            .slice(..)
            .map_async(wgpu::MapMode::Read, move |result| {
                let _ = notify.send(result);
            });
        FrameReadback {
            context: context.clone(),
            pixels: self,
            ready,
        }
    }
}

fn capture_texture(
    ctx: &WgpuContext,
    width: u32,
    height: u32,
    format: wgpu::TextureFormat,
    usage: wgpu::TextureUsages,
) -> wgpu::Texture {
    ctx.device.create_texture(&wgpu::TextureDescriptor {
        label: Some(LABEL),
        size: wgpu::Extent3d {
            width,
            height,
            depth_or_array_layers: 1,
        },
        mip_level_count: 1,
        sample_count: 1,
        dimension: wgpu::TextureDimension::D2,
        format,
        usage: wgpu::TextureUsages::RENDER_ATTACHMENT | usage,
        view_formats: &[],
    })
}

fn unpremultiply(rgba: &mut [u8], srgb: bool) {
    let decode = |byte: u8| {
        let channel = f32::from(byte) / 255.0;
        if !srgb {
            channel
        } else if channel <= 0.04045 {
            channel / 12.92
        } else {
            ((channel + 0.055) / 1.055).powf(2.4)
        }
    };
    let linear: [f32; 256] = std::array::from_fn(|byte| decode(byte as u8));
    for pixel in rgba.as_chunks_mut::<4>().0 {
        let alpha = pixel[3];
        if alpha == 0 || alpha == 255 {
            continue;
        }
        for component in &mut pixel[..3] {
            let straight = (linear[usize::from(*component)] * 255.0 / f32::from(alpha)).min(1.0);
            let encoded = if !srgb {
                straight
            } else if straight <= 0.0031308 {
                12.92 * straight
            } else {
                1.055 * straight.powf(1.0 / 2.4) - 0.055
            };
            *component = (encoded * 255.0).round() as u8;
        }
    }
}

fn encode_rgba(rgba: &[u8], width: u32, height: u32) -> Result<Vec<u8>> {
    let mut png = Vec::new();
    image::codecs::png::PngEncoder::new_with_quality(
        &mut png,
        image::codecs::png::CompressionType::Fast,
        image::codecs::png::FilterType::Adaptive,
    )
    .write_image(rgba, width, height, image::ExtendedColorType::Rgba8)?;
    Ok(png)
}

fn draw_capture(
    encoder: &mut wgpu::CommandEncoder,
    texture: &wgpu::Texture,
    pipeline: &wgpu::RenderPipeline,
    group: &wgpu::BindGroup,
) {
    let view = texture.create_view(&Default::default());
    let mut pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
        label: Some(LABEL),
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
    pass.set_pipeline(pipeline);
    pass.set_bind_group(0, group, &[]);
    pass.draw(0..3, 0..1);
}

fn scaled_dimensions(width: u32, height: u32, max_size: u32) -> (u32, u32) {
    let edge = width.max(height);
    if edge <= max_size {
        return (width, height);
    }
    let scale = |dimension| ((u64::from(dimension) * u64::from(max_size)) / u64::from(edge)) as u32;
    (scale(width).max(1), scale(height).max(1))
}
