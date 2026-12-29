//! Sample decoder images on WGPU's Vulkan queue without registering foreign images
//! in WGPU's layout tracker. Each source keeps its descriptors until its fence retires.

use super::{CopyMode, NativeDmaBufInterop, copy, import};
use crate::renderer::{WgpuContext, YuvUniforms};
use crate::video::{NativeDmaBufFrame, VideoFrame};
use anyhow::{Context, Result, ensure};
use ash::vk;
use std::sync::Arc;

pub(super) struct Pipeline {
    device: ash::Device,
    set_layout: vk::DescriptorSetLayout,
    layout: vk::PipelineLayout,
    pass: vk::RenderPass,
    pipeline: vk::Pipeline,
    sampler: vk::Sampler,
}

impl Drop for Pipeline {
    fn drop(&mut self) {
        // SAFETY: each binding holds the pipeline through command-buffer retirement.
        unsafe {
            self.device.destroy_pipeline(self.pipeline, None);
            self.device.destroy_render_pass(self.pass, None);
            self.device.destroy_pipeline_layout(self.layout, None);
            self.device
                .destroy_descriptor_set_layout(self.set_layout, None);
            self.device.destroy_sampler(self.sampler, None);
        }
    }
}

fn shader() -> Result<Vec<u32>> {
    // Keep colour, range, HDR mapping, crop and orientation identical to the
    // copied-plane shader. The raw pass uses a per-submission push constant.
    let body = include_str!("../../shaders/native_nv12_blit.wgsl")
        .replace("@group(0) @binding(0) var<uniform>", "var<push_constant>")
        .replace("textureSample(t_y, samp, uv)", "textureSample(t_y, samp, uv * vec2<f32>(uniforms.matrix_b.w, uniforms.sampling_geometry.w))")
        .replace("textureSample(t_uv, samp, chroma_uv)", "textureSample(t_uv, samp, chroma_uv * vec2<f32>(uniforms.matrix_b.w, uniforms.sampling_geometry.w))");
    let module = naga::front::wgsl::parse_str(&body)
        .map_err(|e| anyhow::anyhow!("{}", e.emit_to_string(&body)))?;
    let info = naga::valid::Validator::new(
        naga::valid::ValidationFlags::all(),
        naga::valid::Capabilities::PUSH_CONSTANT,
    )
    .validate(&module)?;
    Ok(naga::back::spv::write_vec(
        &module,
        &info,
        &Default::default(),
        None,
    )?)
}

impl Pipeline {
    fn new(device: &ash::Device) -> Result<Self> {
        let mut resources = Self {
            device: device.clone(),
            set_layout: vk::DescriptorSetLayout::null(),
            layout: vk::PipelineLayout::null(),
            pass: vk::RenderPass::null(),
            pipeline: vk::Pipeline::null(),
            sampler: vk::Sampler::null(),
        };
        let bindings = [1, 2, 3].map(|index| {
            vk::DescriptorSetLayoutBinding::default()
                .binding(index)
                .descriptor_type(if index == 3 {
                    vk::DescriptorType::SAMPLER
                } else {
                    vk::DescriptorType::SAMPLED_IMAGE
                })
                .descriptor_count(1)
                .stage_flags(vk::ShaderStageFlags::FRAGMENT)
        });
        let ranges = [vk::PushConstantRange::default()
            .stage_flags(vk::ShaderStageFlags::FRAGMENT)
            .size(std::mem::size_of::<YuvUniforms>() as u32)];
        let attachments = [vk::AttachmentDescription::default()
            .format(vk::Format::R8G8B8A8_SRGB)
            .samples(vk::SampleCountFlags::TYPE_1)
            .load_op(vk::AttachmentLoadOp::DONT_CARE)
            .store_op(vk::AttachmentStoreOp::STORE)
            .initial_layout(vk::ImageLayout::COLOR_ATTACHMENT_OPTIMAL)
            .final_layout(vk::ImageLayout::COLOR_ATTACHMENT_OPTIMAL)];
        let colors = [vk::AttachmentReference {
            attachment: 0,
            layout: vk::ImageLayout::COLOR_ATTACHMENT_OPTIMAL,
        }];
        let subpasses = [vk::SubpassDescription::default()
            .pipeline_bind_point(vk::PipelineBindPoint::GRAPHICS)
            .color_attachments(&colors)];
        // SAFETY: these objects belong to the live device. Partial initialization
        // is cleaned up by the null-initialized owner above.
        unsafe {
            resources.set_layout = device.create_descriptor_set_layout(
                &vk::DescriptorSetLayoutCreateInfo::default().bindings(&bindings),
                None,
            )?;
            resources.layout = device.create_pipeline_layout(
                &vk::PipelineLayoutCreateInfo::default()
                    .set_layouts(std::slice::from_ref(&resources.set_layout))
                    .push_constant_ranges(&ranges),
                None,
            )?;
            resources.pass = device.create_render_pass(
                &vk::RenderPassCreateInfo::default()
                    .attachments(&attachments)
                    .subpasses(&subpasses),
                None,
            )?;
            resources.sampler = device.create_sampler(
                &vk::SamplerCreateInfo::default()
                    .mag_filter(vk::Filter::LINEAR)
                    .min_filter(vk::Filter::LINEAR)
                    .address_mode_u(vk::SamplerAddressMode::CLAMP_TO_EDGE)
                    .address_mode_v(vk::SamplerAddressMode::CLAMP_TO_EDGE),
                None,
            )?;
            let code = shader()?;
            let module = device
                .create_shader_module(&vk::ShaderModuleCreateInfo::default().code(&code), None)?;
            let stages = [
                vk::PipelineShaderStageCreateInfo::default()
                    .stage(vk::ShaderStageFlags::VERTEX)
                    .module(module)
                    .name(c"vs_main"),
                vk::PipelineShaderStageCreateInfo::default()
                    .stage(vk::ShaderStageFlags::FRAGMENT)
                    .module(module)
                    .name(c"fs_main"),
            ];
            let input = vk::PipelineVertexInputStateCreateInfo::default();
            let assembly = vk::PipelineInputAssemblyStateCreateInfo::default()
                .topology(vk::PrimitiveTopology::TRIANGLE_LIST);
            let viewport = vk::PipelineViewportStateCreateInfo::default()
                .viewport_count(1)
                .scissor_count(1);
            let raster = vk::PipelineRasterizationStateCreateInfo::default().line_width(1.0);
            let samples = vk::PipelineMultisampleStateCreateInfo::default()
                .rasterization_samples(vk::SampleCountFlags::TYPE_1);
            let writes = [vk::PipelineColorBlendAttachmentState::default()
                .color_write_mask(vk::ColorComponentFlags::RGBA)];
            let blending = vk::PipelineColorBlendStateCreateInfo::default().attachments(&writes);
            let dynamics = [vk::DynamicState::VIEWPORT, vk::DynamicState::SCISSOR];
            let dynamic = vk::PipelineDynamicStateCreateInfo::default().dynamic_states(&dynamics);
            let create = vk::GraphicsPipelineCreateInfo::default()
                .stages(&stages)
                .vertex_input_state(&input)
                .input_assembly_state(&assembly)
                .viewport_state(&viewport)
                .rasterization_state(&raster)
                .multisample_state(&samples)
                .color_blend_state(&blending)
                .dynamic_state(&dynamic)
                .layout(resources.layout)
                .render_pass(resources.pass);
            let result =
                device.create_graphics_pipelines(vk::PipelineCache::null(), &[create], None);
            device.destroy_shader_module(module, None);
            resources.pipeline = result.map_err(|(created, error)| {
                for pipeline in created {
                    device.destroy_pipeline(pipeline, None);
                }
                error
            })?[0];
        }
        Ok(resources)
    }
}

pub(super) struct Binding {
    pipeline: Arc<Pipeline>,
    pool: vk::DescriptorPool,
    set: vk::DescriptorSet,
    planes: [vk::ImageView; 2],
    framebuffer: vk::Framebuffer,
    target: vk::Image,
    _view: wgpu::TextureView,
    extent: vk::Extent2D,
    uniforms: Option<YuvUniforms>,
}

impl Drop for Binding {
    fn drop(&mut self) {
        // SAFETY: the source fence has completed and the owning image and
        // destination view still outlive this binding.
        unsafe {
            let device = &self.pipeline.device;
            device.destroy_framebuffer(self.framebuffer, None);
            device.destroy_descriptor_pool(self.pool, None);
            for plane in self.planes {
                device.destroy_image_view(plane, None);
            }
        }
    }
}

fn plane_format(format: vk::Format, uv: bool) -> vk::Format {
    match (format, uv) {
        (vk::Format::G8_B8R8_2PLANE_420_UNORM, false) => vk::Format::R8_UNORM,
        (vk::Format::G8_B8R8_2PLANE_420_UNORM, true) => vk::Format::R8G8_UNORM,
        (vk::Format::G10X6_B10X6R10X6_2PLANE_420_UNORM_3PACK16, false) => {
            vk::Format::R10X6_UNORM_PACK16
        }
        (vk::Format::G10X6_B10X6R10X6_2PLANE_420_UNORM_3PACK16, true) => {
            vk::Format::R10X6G10X6_UNORM_2PACK16
        }
        _ => format,
    }
}

impl Binding {
    fn new(
        pipeline: Arc<Pipeline>,
        source: &import::ImportedSource,
        target: &wgpu::Texture,
    ) -> Result<Self> {
        let view = target.create_view(&Default::default());
        let mut binding = Self {
            pipeline,
            pool: vk::DescriptorPool::null(),
            set: vk::DescriptorSet::null(),
            planes: [vk::ImageView::null(); 2],
            framebuffer: vk::Framebuffer::null(),
            target: copy::raw_texture_handle(target)?,
            _view: view,
            extent: vk::Extent2D {
                width: target.width(),
                height: target.height(),
            },
            uniforms: None,
        };
        let device = &binding.pipeline.device;
        // SAFETY: all descriptor and framebuffer inputs are retained by this
        // binding or by the containing source. Only the views are borrowed.
        unsafe {
            for (index, plane) in [source.y, source.uv].into_iter().enumerate() {
                let layer = &source.layers[plane.layer_index];
                let format = plane_format(layer.format, index == 1);
                binding.planes[index] = device.create_image_view(
                    &vk::ImageViewCreateInfo::default()
                        .image(layer.image)
                        .view_type(vk::ImageViewType::TYPE_2D)
                        .format(format)
                        .subresource_range(copy::color_range().aspect_mask(plane.aspect)),
                    None,
                )?;
            }
            let sizes = [
                vk::DescriptorPoolSize {
                    ty: vk::DescriptorType::SAMPLED_IMAGE,
                    descriptor_count: 2,
                },
                vk::DescriptorPoolSize {
                    ty: vk::DescriptorType::SAMPLER,
                    descriptor_count: 1,
                },
            ];
            binding.pool = device.create_descriptor_pool(
                &vk::DescriptorPoolCreateInfo::default()
                    .max_sets(1)
                    .pool_sizes(&sizes),
                None,
            )?;
            binding.set = device.allocate_descriptor_sets(
                &vk::DescriptorSetAllocateInfo::default()
                    .descriptor_pool(binding.pool)
                    .set_layouts(std::slice::from_ref(&binding.pipeline.set_layout)),
            )?[0];
            let images = binding.planes.map(|plane| {
                vk::DescriptorImageInfo::default()
                    .image_view(plane)
                    .image_layout(vk::ImageLayout::SHADER_READ_ONLY_OPTIMAL)
            });
            let sampler = vk::DescriptorImageInfo::default().sampler(binding.pipeline.sampler);
            let writes = [
                vk::WriteDescriptorSet::default()
                    .dst_set(binding.set)
                    .dst_binding(1)
                    .descriptor_type(vk::DescriptorType::SAMPLED_IMAGE)
                    .image_info(&images[..1]),
                vk::WriteDescriptorSet::default()
                    .dst_set(binding.set)
                    .dst_binding(2)
                    .descriptor_type(vk::DescriptorType::SAMPLED_IMAGE)
                    .image_info(&images[1..]),
                vk::WriteDescriptorSet::default()
                    .dst_set(binding.set)
                    .dst_binding(3)
                    .descriptor_type(vk::DescriptorType::SAMPLER)
                    .image_info(std::slice::from_ref(&sampler)),
            ];
            device.update_descriptor_sets(&writes, &[]);
            let output = binding
                ._view
                .as_hal::<wgpu_hal::vulkan::Api, _, _>(|view| view.map(|view| view.raw_handle()))
                .context("Expected a Vulkan colour attachment")?;
            binding.framebuffer = device.create_framebuffer(
                &vk::FramebufferCreateInfo::default()
                    .render_pass(binding.pipeline.pass)
                    .attachments(&[output])
                    .width(binding.extent.width)
                    .height(binding.extent.height)
                    .layers(1),
                None,
            )?;
        }
        Ok(binding)
    }

    fn record(
        &mut self,
        source: &import::ImportedSource,
        family: u32,
        command: vk::CommandBuffer,
        uniforms: YuvUniforms,
    ) -> Result<()> {
        let device = &self.pipeline.device;
        let barriers = |acquire: bool| {
            source
                .layers
                .iter()
                .map(|layer| {
                    let (from, to) = if acquire {
                        (vk::QUEUE_FAMILY_FOREIGN_EXT, family)
                    } else {
                        (family, vk::QUEUE_FAMILY_FOREIGN_EXT)
                    };
                    let (old, new) = if acquire {
                        (
                            vk::ImageLayout::GENERAL,
                            vk::ImageLayout::SHADER_READ_ONLY_OPTIMAL,
                        )
                    } else {
                        (
                            vk::ImageLayout::SHADER_READ_ONLY_OPTIMAL,
                            vk::ImageLayout::GENERAL,
                        )
                    };
                    vk::ImageMemoryBarrier::default()
                        .image(layer.image)
                        .subresource_range(copy::full_layer_range(layer))
                        .old_layout(old)
                        .new_layout(new)
                        .src_queue_family_index(from)
                        .dst_queue_family_index(to)
                        .src_access_mask(if acquire {
                            vk::AccessFlags::empty()
                        } else {
                            vk::AccessFlags::SHADER_READ
                        })
                        .dst_access_mask(if acquire {
                            vk::AccessFlags::SHADER_READ
                        } else {
                            vk::AccessFlags::empty()
                        })
                })
                .collect::<Vec<_>>()
        };
        let area = vk::Rect2D::default().extent(self.extent);
        let viewport = vk::Viewport {
            width: self.extent.width as f32,
            height: self.extent.height as f32,
            max_depth: 1.0,
            ..Default::default()
        };
        // SAFETY: the caller holds the pool lock and has retired the previous use.
        // WGPU established the attachment layout before this submission. The
        // external surfaces leave in GENERAL under their producer's ownership.
        unsafe {
            device.begin_command_buffer(command, &vk::CommandBufferBeginInfo::default())?;
            device.cmd_pipeline_barrier(
                command,
                vk::PipelineStageFlags::ALL_COMMANDS,
                vk::PipelineStageFlags::FRAGMENT_SHADER,
                vk::DependencyFlags::empty(),
                &[],
                &[],
                &barriers(true),
            );
            device.cmd_begin_render_pass(
                command,
                &vk::RenderPassBeginInfo::default()
                    .render_pass(self.pipeline.pass)
                    .framebuffer(self.framebuffer)
                    .render_area(area),
                vk::SubpassContents::INLINE,
            );
            device.cmd_bind_pipeline(
                command,
                vk::PipelineBindPoint::GRAPHICS,
                self.pipeline.pipeline,
            );
            device.cmd_set_viewport(command, 0, &[viewport]);
            device.cmd_set_scissor(command, 0, &[area]);
            device.cmd_bind_descriptor_sets(
                command,
                vk::PipelineBindPoint::GRAPHICS,
                self.pipeline.layout,
                0,
                &[self.set],
                &[],
            );
            device.cmd_push_constants(
                command,
                self.pipeline.layout,
                vk::ShaderStageFlags::FRAGMENT,
                0,
                bytemuck::bytes_of(&uniforms),
            );
            device.cmd_draw(command, 3, 1, 0, 0);
            device.cmd_end_render_pass(command);
            device.cmd_pipeline_barrier(
                command,
                vk::PipelineStageFlags::FRAGMENT_SHADER,
                vk::PipelineStageFlags::ALL_COMMANDS,
                vk::DependencyFlags::empty(),
                &[],
                &[],
                &barriers(false),
            );
            device.end_command_buffer(command)?;
        }
        self.uniforms = Some(uniforms);
        Ok(())
    }
}

impl NativeDmaBufInterop {
    pub(in crate::renderer) fn can_sample(&self) -> bool {
        !self.sample_rejected
    }

    pub(in crate::renderer) fn sample(
        &mut self,
        ctx: &WgpuContext,
        frame: &VideoFrame,
        descriptor: &NativeDmaBufFrame,
        output: &wgpu::Texture,
        mut uniforms: YuvUniforms,
    ) -> Result<bool> {
        ensure!(!self.sample_rejected, "Sampling unavailable");
        if self.active_session_id != Some(frame.session_id) {
            self.clear_sources()?;
            self.active_session_id = Some(frame.session_id);
        }
        let (width, height) = (frame.width, frame.height);
        let (aw, ah) = descriptor.allocation_extent.unwrap_or((width, height));
        uniforms.matrix_b[3] = width as f32 / aw as f32;
        uniforms.sampling_geometry[3] = height as f32 / ah as f32;
        if descriptor.planes[0].drm_fourcc == u32::from_le_bytes(*b"P010") {
            // A 10-bit plane view normalizes the high bits by 1023 directly.
            let scale = 1023.0 * 64.0 / 65535.0;
            uniforms.geometry_and_range[2] /= scale;
            uniforms.chroma_and_transfer[0] /= scale;
            uniforms.geometry_and_range[3] *= scale;
            uniforms.chroma_and_transfer[1] *= scale;
        }
        self.reap_completed();
        let key = import::descriptor_key(descriptor, width, height, true);
        let hit = self.sources.contains_key(&key);
        self.prepare_source_slot(key)?;
        if self.sampling.is_none() {
            self.sampling = Some(Arc::new(Pipeline::new(&self.device)?));
        }
        if !hit {
            let source = self.import_cached_source(descriptor, width, height, true)?;
            self.sources.insert(key, source);
        }
        let source = self
            .sources
            .get_mut(&key)
            .context("Missing imported surface")?;
        source.try_reset(&self.device, false)?;
        source.select_copy_mode(CopyMode::Sampled);
        let target = copy::raw_texture_handle(output)?;
        if source
            .sampled
            .as_ref()
            .is_none_or(|binding| binding.target != target)
        {
            source.sampled = Some(Binding::new(
                self.sampling.as_ref().unwrap().clone(),
                &source.imported,
                output,
            )?);
        }
        let binding = source.sampled.as_mut().unwrap();
        if binding.uniforms != Some(uniforms) {
            let _lock = self.command_pool.access.lock();
            if source.has_submitted {
                // SAFETY: try_reset waited for this command's previous use.
                unsafe {
                    self.device.reset_command_buffer(
                        source.command_buffer,
                        vk::CommandBufferResetFlags::empty(),
                    )?;
                }
            }
            binding.record(
                &source.imported,
                self.queue_family_index,
                source.command_buffer,
                uniforms,
            )?;
            source.has_submitted = true;
        }
        let wait = import::import_producer_fence(
            &self.external_semaphore_fd,
            source.producer_semaphore,
            descriptor.acquire_fence.as_deref(),
        )?;
        let mut submit =
            vk::SubmitInfo::default().command_buffers(std::slice::from_ref(&source.command_buffer));
        let stages = [vk::PipelineStageFlags::FRAGMENT_SHADER];
        if wait {
            submit = submit
                .wait_semaphores(std::slice::from_ref(&source.producer_semaphore))
                .wait_dst_stage_mask(&stages);
        }
        ctx.with_raw_queue_lock(|| {
            // SAFETY: the queue is serialized and a successful submission
            // retains the source, descriptor set, attachment view and fence.
            unsafe {
                self.device
                    .queue_submit(self.queue, &[submit], source.fence)
            }
        })?;
        source.fence_in_flight = true;
        source.owner = Some(frame.storage.clone());
        Ok(hit)
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn raw_shader_preserves_yuv_layout() {
        assert_eq!(std::mem::size_of::<super::YuvUniforms>(), 128);
        assert_eq!(super::shader().unwrap()[0], 0x0723_0203);
    }
}
