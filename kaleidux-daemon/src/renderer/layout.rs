//! Computes a bounded content rectangle shared by Wayland and X11 presentation.
//! Margins use physical pixels in top, left, bottom, right order.

pub(super) fn content_rect(width: u32, height: u32, margin: [u32; 4]) -> (u32, u32, u32, u32) {
    let [top, left, bottom, right] = margin;
    let x = left.min(width.saturating_sub(1));
    let y = top.min(height.saturating_sub(1));
    let content_width = width.saturating_sub(x).saturating_sub(right).max(1);
    let content_height = height.saturating_sub(y).saturating_sub(bottom).max(1);
    (x, y, content_width, content_height)
}

pub(super) struct LayerPlacement {
    pub(super) progress: f32,
    pub(super) rect: [f32; 4],
    /// Centered cover scales, or a tiled repeat count when the third item is one.
    pub(super) uv: [f32; 4],
}

impl Default for LayerPlacement {
    fn default() -> Self {
        Self {
            progress: 1.0,
            rect: [0.0, 0.0, 1.0, 1.0],
            uv: [1.0, 1.0, 0.0, 0.0],
        }
    }
}

pub(crate) fn vertical_cover_anchor(aspect: f32) -> f32 {
    let t = ((aspect - 2.0) / 0.5).clamp(0.0, 1.0);
    0.5 - 0.1 * t * t * (3.0 - 2.0 * t)
}

fn cover_scales(width: u32, height: u32, source_aspect: f32) -> [f32; 4] {
    let ratio = (width as f32 / height as f32) / source_aspect;
    [ratio.min(1.0), (1.0 / ratio).min(1.0), 0.0, 0.0]
}

impl super::Renderer {
    pub(super) fn layer_placement(&self, progress: f32, current: bool) -> LayerPlacement {
        if self.shader_wallpaper().is_some() {
            return LayerPlacement {
                progress,
                ..Default::default()
            };
        }
        let (x, y, width, height) =
            content_rect(self.config.width, self.config.height, self.margin);
        let rect = [
            x as f32 / self.config.width as f32,
            y as f32 / self.config.height as f32,
            width as f32 / self.config.width as f32,
            height as f32 / self.config.height as f32,
        ];
        let (aspect, tiled, dimensions) = if current {
            (
                self.current_aspect,
                self.tiled_image,
                self.current_texture_size,
            )
        } else {
            (
                self.prev_aspect,
                self.prev_tiled_image,
                self.prev_texture_size,
            )
        };
        let uv = if tiled && let Some((source_width, source_height)) = dimensions {
            [
                width as f32 / source_width as f32,
                height as f32 / source_height as f32,
                1.0,
                0.0,
            ]
        } else {
            let mut scales = cover_scales(width, height, aspect);
            scales[3] = vertical_cover_anchor(width as f32 / height as f32);
            scales
        };
        LayerPlacement { progress, rect, uv }
    }

    pub(crate) fn content_size(&self) -> (u32, u32) {
        let (_, _, width, height) =
            content_rect(self.config.width, self.config.height, self.margin);
        (width, height)
    }

    pub(super) fn layout_uniform(&self) -> [f32; 4] {
        let (width, height) = self.content_size();
        [
            width as f32,
            height as f32,
            f32::from(self.prev_tiled_image),
            f32::from(self.tiled_image),
        ]
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn depth_uses_the_same_center_crop_as_the_wallpaper() {
        assert_eq!(
            super::cover_scales(1280, 720, 32.0 / 9.0),
            [0.5, 1.0, 0.0, 0.0]
        );
        assert_eq!(
            super::cover_scales(1280, 720, 8.0 / 9.0),
            [1.0, 0.5, 0.0, 0.0]
        );
    }

    #[test]
    fn margin_order_and_oversized_insets_stay_inside_the_surface() {
        assert_eq!(
            super::content_rect(1920, 1080, [40, 20, 20, 20]),
            (20, 40, 1880, 1020)
        );
        assert_eq!(super::content_rect(10, 5, [99; 4]), (9, 4, 1, 1));
    }

    #[test]
    fn span_views_share_one_seam_for_offset_outputs() {
        let outputs = [
            ("left".to_owned(), (-960, -270, 960, 540)),
            ("right".to_owned(), (0, -90, 960, 360)),
        ];
        let mut views = super::span_views(&outputs);
        let (_, left) = views.next().unwrap();
        let (_, right) = views.next().unwrap();
        assert_eq!(left.canvas, (1920, 540));
        assert_eq!(left.viewport_uv, [0.0, 0.0, 0.5, 1.0]);
        assert_eq!(right.viewport_uv, [0.5, 1.0 / 3.0, 0.5, 2.0 / 3.0]);
        assert_eq!(right.canvas_for_pixels((1920, 720)), (3840, 1080));
        assert!(super::span_views(&outputs[..1]).next().is_none());
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct SpanView {
    canvas: (u32, u32),
    logical_size: (u32, u32),
    pub(super) viewport_uv: [f32; 4],
}

impl SpanView {
    pub(super) fn aspect(self) -> f32 {
        self.canvas.0 as f32 / self.canvas.1 as f32
    }

    fn canvas_for_pixels(self, pixels: (u32, u32)) -> (u32, u32) {
        let scale = (f64::from(pixels.0) / f64::from(self.logical_size.0))
            .max(f64::from(pixels.1) / f64::from(self.logical_size.1));
        (
            (f64::from(self.canvas.0) * scale).ceil() as u32,
            (f64::from(self.canvas.1) * scale).ceil() as u32,
        )
    }
}

pub(crate) type OutputRect = (i32, i32, u32, u32);

/// Express each logical output rectangle in one desktop coordinate space.
pub(crate) fn span_views(
    outputs: &[(String, OutputRect)],
) -> impl Iterator<Item = (&str, SpanView)> {
    let bounds = outputs.iter().fold(None, |bounds, (_, (x, y, w, h))| {
        let [left, top, right, bottom] = bounds.unwrap_or([i64::MAX, i64::MAX, i64::MIN, i64::MIN]);
        let (x, y) = (i64::from(*x), i64::from(*y));
        Some([
            left.min(x),
            top.min(y),
            right.max(x + i64::from(*w)),
            bottom.max(y + i64::from(*h)),
        ])
    });
    outputs.iter().filter_map(move |(name, (x, y, w, h))| {
        let [left, top, right, bottom] = bounds?;
        let width = u32::try_from(right - left).ok()?;
        let height = u32::try_from(bottom - top).ok()?;
        if *w == 0 || *h == 0 || (width, height) == (*w, *h) {
            return None;
        }
        let (cw, ch) = (width as f32, height as f32);
        Some((
            name.as_str(),
            SpanView {
                canvas: (width, height),
                logical_size: (*w, *h),
                viewport_uv: [
                    (i64::from(*x) - left) as f32 / cw,
                    (i64::from(*y) - top) as f32 / ch,
                    *w as f32 / cw,
                    *h as f32 / ch,
                ],
            },
        ))
    })
}

impl super::Renderer {
    pub(crate) fn set_span_view(&mut self, view: Option<SpanView>) {
        if self.span_view != view {
            self.span_view = view;
            self.needs_redraw = true;
            if let Some(mut uniforms) = self.last_yuv_uniforms {
                uniforms.viewport_uv = view.map_or([0.0, 0.0, 1.0, 1.0], |view| view.viewport_uv);
                let (width, height) = self.content_size();
                uniforms.geometry_and_range[0] =
                    view.map_or(width as f32 / height as f32, SpanView::aspect);
                self.ctx
                    .write_buffer(&self.yuv_uniform_buffer, 0, bytemuck::bytes_of(&uniforms));
                self.last_yuv_uniforms = Some(uniforms);
            }
        }
    }

    pub(crate) fn span_canvas_size(&self) -> Option<(u32, u32)> {
        self.span_view
            .map(|view| view.canvas_for_pixels((self.config.width, self.config.height)))
    }

    pub(super) fn span_crop(&self, current: bool) -> [f32; 4] {
        let (raw, aspect) = if current {
            (self.current_span_source, self.current_aspect)
        } else {
            (self.prev_span_source, self.prev_aspect)
        };
        let Some(view) = self.span_view.filter(|_| raw) else {
            return [0.0; 4];
        };
        let [x, y, width, height] = view.viewport_uv;
        let [sx, sy, _, _] = cover_scales(view.canvas.0, view.canvas.1, aspect.max(f32::EPSILON));
        [
            (x - 0.5) * sx + 0.5,
            y * sy + (1.0 - sy) * vertical_cover_anchor(view.aspect()),
            width * sx,
            height * sy,
        ]
    }
}
