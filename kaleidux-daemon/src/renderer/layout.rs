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
            cover_scales(width, height, aspect)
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
}
