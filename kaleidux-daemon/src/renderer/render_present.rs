use crate::observability::present::RendererPresentKind;
use smithay_client_toolkit::shell::WaylandSurface;
use tracing::{debug, error, warn};

use super::{BackendContext, TransitionUniforms, render_blit::BlitSource};

impl super::Renderer {
    pub fn render(
        &mut self,
        context: BackendContext,
        _frame_time: std::time::Instant,
    ) -> anyhow::Result<()> {
        let render_start = std::time::Instant::now();
        let frame_time = render_start;

        if !self.transition_active
            && !self.content_swap_pending
            && self.has_previous_render_texture()
        {
            self.release_prev_texture("render idle cleanup");
        }
        // CRITICAL: Reset per-frame state at the start of each render cycle
        // This flag tracks whether a transition was rendered in THIS frame
        self.transition_rendered_this_frame = false;

        // CRITICAL: Always render if transition is in progress, even if needs_redraw is false
        // This ensures transitions continue smoothly
        if !self.configured {
            // Try to configure one last time if we have dimensions
            if self.config.width > 0 && self.config.height > 0 {
                let _ = self.resize_checked(self.config.width, self.config.height);
            }
            if !self.configured {
                return Ok(()); // Skip render until configured
            }
        }

        // Always render if transition is active, regardless of needs_redraw
        if !self.transition_active && !self.needs_redraw {
            return Ok(()); // Skip render if no transition and no redraw needed
        }

        // If we are here, we are going to render.
        // CRITICAL: Always keep needs_redraw=true during transitions to ensure continuous rendering
        // This ensures transitions complete smoothly without getting stuck
        // Note: Don't reset needs_redraw here - do it AFTER we've actually rendered and presented

        let surface_acquire_start = std::time::Instant::now();
        let output = match self.surface.get_current_texture() {
            Ok(t) => t,
            Err(wgpu::SurfaceError::Lost) => {
                warn!(
                    "Surface Lost for {}. Marking not-configured to trigger re-creation.",
                    self.name
                );
                self.configured = false;
                self.needs_redraw = true; // Retry ASAP
                self.frame_callback_pending = false; // Callback won't fire for lost surface
                return Ok(());
            }
            Err(wgpu::SurfaceError::Outdated) => {
                warn!("Surface Outdated for {}. Reconfiguring.", self.name);
                self.configured = false;
                self.needs_redraw = true; // Retry ASAP
                self.frame_callback_pending = false; // Callback won't fire for outdated surface
                return Ok(());
            }
            Err(e) => {
                let err_str = e.to_string();
                if err_str.contains("timeout") {
                    debug!(
                        "Surface acquisition timeout for {}, skipping frame.",
                        self.name
                    );
                    self.needs_redraw = true; // Try again next loop
                    return Ok(());
                }
                error!(
                    "Failed to get current surface texture for {}: {}",
                    self.name, err_str
                );
                return Ok(());
            }
        };
        let surface_acquire_duration = surface_acquire_start.elapsed();
        if surface_acquire_duration > std::time::Duration::from_millis(8)
            && crate::wayland::trace_frame_events_enabled()
        {
            tracing::trace!(
                "[FRAME] {}: Surface acquisition took {:.1}ms",
                self.name,
                surface_acquire_duration.as_secs_f64() * 1000.0
            );
        }
        let mut encoder = self
            .ctx
            .device
            .create_command_encoder(&wgpu::CommandEncoderDescriptor {
                label: Some("Main Render Encoder"),
            });

        if !self.render_transition_layer(&mut encoder, frame_time) {
            return Ok(());
        }
        let capture = self.composited_capture_target();

        // Removed the "else if self.transition_active { ... }" block because we moved ensure_composition_texture
        // to the top and we log missing resources above.

        if !self.transition_active {
            let uniforms = TransitionUniforms {
                progress: 1.0,
                screen_aspect: self.content_size().0 as f32 / self.content_size().1 as f32,
                prev_aspect: 1.0,
                next_aspect: self.current_aspect,
                params: [[0.0; 4]; 7],
                layout: self.layout_uniform(),
                prev_crop: self.span_crop(false),
                next_crop: self.span_crop(true),
            };
            self.write_uniforms_if_changed(uniforms);
        }

        let blit_source = match self.select_blit_source() {
            Some(source) => source,
            None => {
                self.present_black_frame(context, encoder, output, capture, render_start);
                return Ok(());
            }
        };

        let is_comp = blit_source == BlitSource::Composition;
        let final_yuv = if blit_source == BlitSource::Current && !self.transition_active {
            self.active_yuv_source
        } else {
            None
        };
        if final_yuv.is_none() && !self.ensure_blit_bind_group(blit_source) {
            return Ok(());
        }

        let view = capture
            .as_ref()
            .unwrap_or(&output.texture)
            .create_view(&Default::default());
        let size = [self.config.width, self.config.height];
        let stage_base = self.layers.base_view(&self.ctx, size[0], size[1]);
        let format = if stage_base.is_some() {
            super::layer_pipeline::FILTER_FORMAT
        } else {
            self.config.format
        };
        // Filters sample the established base blit, including its crop and margins.
        let blit_pipeline = match final_yuv.map(|source| source.format) {
            Some(super::YuvFormat::Nv12) => self.ctx.get_native_nv12_blit_pipeline(format),
            Some(super::YuvFormat::P010) => self.ctx.get_native_nv12_blit_pipeline(format),
            Some(super::YuvFormat::I420) => self.ctx.get_final_i420_blit_pipeline(format),
            None => self.ctx.get_blit_pipeline(format),
        };

        {
            let mut render_pass = encoder.begin_render_pass(&wgpu::RenderPassDescriptor {
                label: Some("Blit Render Pass"),
                color_attachments: &[Some(wgpu::RenderPassColorAttachment {
                    view: stage_base.unwrap_or(&view),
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

            let (x, y, width, height) =
                super::layout::content_rect(self.config.width, self.config.height, self.margin);
            render_pass.set_viewport(x as f32, y as f32, width as f32, height as f32, 0.0, 1.0);
            render_pass.set_scissor_rect(x, y, width, height);
            if let Some(source) = final_yuv {
                let bg = match source.format {
                    super::YuvFormat::Nv12 => self.final_nv12_bind_group.as_ref(),
                    super::YuvFormat::P010 => self.final_p010_bind_group.as_ref(),
                    super::YuvFormat::I420 => self.final_i420_bind_group.as_ref(),
                }
                .expect("active final YUV source requires its persistent bind group");
                render_pass.set_pipeline(&blit_pipeline);
                render_pass.set_bind_group(0, bg.as_ref(), &[]);
                render_pass.draw(0..3, 0..1);
            } else if let Some(bg) = &self.blit_bind_group {
                render_pass.set_pipeline(&blit_pipeline);
                render_pass.set_bind_group(0, bg.as_ref(), &[]);
                render_pass.draw(0..3, 0..1);
            } else {
                error!(
                    "[RENDER] {}: blit_bind_group is None, cannot render!",
                    self.name
                );
                return Ok(());
            }
        } // render_pass dropped here

        if self.layers.requires_composition() {
            let progress = if self.transition_active {
                self.transition_progress
            } else {
                1.0
            };
            let placement = self.layer_placement(progress, blit_source != BlitSource::Prev);
            self.layers
                .render(&self.ctx, &mut encoder, &view, size, frame_time, placement);
        }
        self.submit_surface_frame(encoder, capture, &output.texture);
        if let (Some(source), Some(metrics)) = (final_yuv, &self.metrics) {
            use crate::observability::video_backend::VideoBackendMetricKind;
            let metric = match source.origin {
                super::YuvOrigin::Cpu => VideoBackendMetricKind::CpuFinalYuvSample,
                super::YuvOrigin::DmaBuf => VideoBackendMetricKind::AppsinkFinalYuvSample,
                super::YuvOrigin::NativeDmaBuf => VideoBackendMetricKind::NativeFinalYuvSample,
                super::YuvOrigin::Cuda => VideoBackendMetricKind::CudaFinalYuvSample,
            };
            metrics.record_video_backend_metric(metric);
        }
        // Register the next callback before WGPU attaches/commits this buffer.
        // A callback requested by a separate damage-only commit after present
        // is legal in the protocol, but Hyprland can leave it unscheduled when
        // no new buffer accompanies that commit. That stalled transitions and
        // starved the demand-driven video decoder after its first frame.
        if (self.layer_uses_display_clock()
            || self.transition_active
            || (self.valid_content_type == crate::queue::ContentType::Video
                && self.steady_video_uses_frame_callbacks()))
            && let super::BackendContext::Wayland { surface, qh, .. } = &context
        {
            self.arm_frame_callback_for_present(surface, qh);
        }
        if let super::BackendContext::Wayland {
            surface,
            qh,
            presentation: Some(presentation),
        } = &context
            && self
                .last_presentation_feedback_request
                .is_none_or(|requested| requested.elapsed() >= std::time::Duration::from_secs(1))
        {
            self.last_presentation_feedback_request = Some(std::time::Instant::now());
            presentation.feedback(
                surface.wl_surface(),
                qh,
                crate::wayland::presentation::FeedbackData {
                    output: self.name.clone(),
                    requested_at: std::time::Instant::now(),
                },
            );
        }
        output.present();
        self.presented_surface_buffer = true;
        if self.display_timer_pending {
            self.display_timer_pending = false;
            self.display_timer_ready = true;
        }

        // Note: frame_callback_pending is reset by the main loop when callback is received
        // Don't reset it here to avoid race conditions

        if !self.transition_active {
            self.transition_start_time = None;
        }

        self.last_present_time = std::time::Instant::now();
        if is_comp || self.transition_active {
            if let Some(m) = &self.metrics {
                m.record_renderer_present(RendererPresentKind::Transition);
            }
        } else if self.valid_content_type == crate::queue::ContentType::Video {
            self.presented_video_session_id = self.active_video_session_id;
            if let Some(m) = &self.metrics {
                m.record_video_frame_presented();
                m.record_video_frame_present_source();
            }
        } else if self.valid_content_type == crate::queue::ContentType::Image {
            if let Some(m) = &self.metrics {
                m.record_static_image_present();
            }
        }

        // CRITICAL: Reset needs_redraw AFTER we've actually rendered and presented
        // This ensures we render at least once for static images
        // We reset to false even for video; video.rs will set it to true
        // when a new frame is uploaded, preventing redundant renders between frames.
        self.needs_redraw = false;

        // Record renderer CPU time
        if let Some(m) = &self.metrics {
            let render_duration = render_start.elapsed();
            m.record_renderer_cpu_time(render_duration);
        }

        Ok(())
    }

    fn has_previous_render_texture(&self) -> bool {
        self.prev_texture.is_some() || self.has_previous_external_render_texture()
    }

    fn has_previous_external_render_texture(&self) -> bool {
        self.prev_external_view.is_some()
    }
}
