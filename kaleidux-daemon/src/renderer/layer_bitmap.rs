//! Prepares bounded RGBA assets and shapes labels with Pango and rasterizes coverage with Cairo.

use anyhow::{Context, Result};
use image::{DynamicImage, ImageReader, RgbaImage};
use std::io::BufReader;
use std::os::unix::fs::OpenOptionsExt;
use std::path::Path;

pub(super) fn read(path: &Path) -> Result<RgbaImage> {
    Ok(decode(path)?.into_rgba8())
}

pub(super) fn depth(path: &Path) -> Result<RgbaImage> {
    let depth = decode(path)?.into_luma16();
    // Bilinear sampling of both bytes preserves all 16 bits in the result.
    Ok(RgbaImage::from_fn(depth.width(), depth.height(), |x, y| {
        let [high, low] = depth.get_pixel(x, y).0[0].to_be_bytes();
        image::Rgba([high, low, 0, 255])
    }))
}

fn decode(path: &Path) -> Result<DynamicImage> {
    let file = std::fs::OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NONBLOCK)
        .open(path)?;
    let metadata = file.metadata()?;
    anyhow::ensure!(
        metadata.is_file() && metadata.len() <= 64 * 1024 * 1024,
        "Layer asset must be a regular file no larger than 64 MiB"
    );
    let mut reader = ImageReader::new(BufReader::new(file)).with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(4096);
    limits.max_image_height = Some(4096);
    limits.max_alloc = Some(64 * 1024 * 1024);
    reader.limits(limits);
    Ok(reader.decode()?)
}

pub(super) fn label(text: &str, font: &str, colour: &str) -> Result<RgbaImage> {
    anyhow::ensure!(
        !text.is_empty()
            && text.len() <= 2048
            && !text.contains('\0')
            && !font.is_empty()
            && font.len() <= 192
            && !font.contains('\0'),
        "Text or font description exceeds the layer limit"
    );
    let [r, g, b, alpha] = crate::media_source::parse_colour(colour)
        .context("Text colour must use #RRGGBB or #RRGGBBAA")?;
    let probe = cairo::ImageSurface::create(cairo::Format::A8, 1, 1)?;
    let context = cairo::Context::new(&probe)?;
    let layout = pangocairo::functions::create_layout(&context);
    let mut font_options = cairo::FontOptions::new()?;
    font_options.set_antialias(cairo::Antialias::Gray);
    font_options.set_hint_style(cairo::HintStyle::Slight);
    font_options.set_hint_metrics(cairo::HintMetrics::Off);
    // Render at two physical pixels per nominal pixel so screens can scale the
    // label without enlarging the hinted strokes from a small source bitmap.
    let pango = layout.context();
    pangocairo::functions::context_set_resolution(&pango, 192.0);
    pangocairo::functions::context_set_font_options(&pango, Some(&font_options));
    let font = pango::FontDescription::from_string(font);
    anyhow::ensure!(
        (0..=192 * pango::SCALE).contains(&font.size()),
        "Label font exceeds 192 points"
    );
    layout.set_font_description(Some(&font));
    layout.set_text(text);
    let (ink, line) = layout.pixel_extents();
    let left = ink.x().min(line.x());
    let top = ink.y().min(line.y());
    let width = (ink.x() + ink.width()).max(line.x() + line.width()) - left + 8;
    let height = (ink.y() + ink.height()).max(line.y() + line.height()) - top + 8;
    anyhow::ensure!(
        (1..=4096).contains(&width) && (1..=1024).contains(&height),
        "Rendered text exceeds 4096 by 1024 pixels"
    );
    let mut surface = cairo::ImageSurface::create(cairo::Format::A8, width, height)?;
    {
        let draw = cairo::Context::new(&surface)?;
        draw.move_to(f64::from(4 - left), f64::from(4 - top));
        draw.set_source_rgba(1.0, 1.0, 1.0, 1.0);
        pangocairo::functions::show_layout(&draw, &layout);
    }
    let stride = surface.stride() as usize;
    let coverage = surface.data()?;
    Ok(RgbaImage::from_fn(width as u32, height as u32, |x, y| {
        let mask = u16::from(coverage[y as usize * stride + x as usize]);
        image::Rgba([r, g, b, ((mask * u16::from(alpha) + 127) / 255) as u8])
    }))
}
