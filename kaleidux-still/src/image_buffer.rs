use std::{fs::File, io::Write, path::Path};

use anyhow::{Context, Result, ensure};
use clap::ValueEnum;
use fast_image_resize::{FilterType, PixelType, ResizeAlg, ResizeOptions, Resizer, images::Image};
use image::ImageReader;

const MAX_DIMENSION: u32 = 8192;

#[derive(Clone, Copy, ValueEnum)]
pub(crate) enum Fit {
    Cover,
    Contain,
    Stretch,
}

/// Write the pixels into a fresh Wayland buffer. The process
/// doesn't map or retain the shared-memory pages after the file is handed off.
pub(crate) fn render(path: &Path, width: u32, height: u32, fit: Fit) -> Result<File> {
    ensure!(
        width > 0 && height > 0 && width <= MAX_DIMENSION && height <= MAX_DIMENSION,
        "Unsupported buffer dimensions {width}×{height}"
    );
    let mut reader = ImageReader::open(path)?.with_guessed_format()?;
    let mut limits = image::Limits::default();
    limits.max_image_width = Some(MAX_DIMENSION);
    limits.max_image_height = Some(MAX_DIMENSION);
    reader.limits(limits);
    let source = reader.decode().context("Decoding wallpaper")?.into_rgba8();
    let (source_width, source_height) = source.dimensions();
    let mut pixels = source.into_raw();

    for pixel in pixels.as_chunks_mut::<4>().0 {
        let [red, green, blue, alpha] = *pixel;
        let blend = |channel| (u32::from(channel) * u32::from(alpha) + 127) / 255;
        let xrgb = 0xff00_0000 | (blend(red) << 16) | (blend(green) << 8) | blend(blue);
        *pixel = xrgb.to_ne_bytes();
    }

    let pixels = if (source_width, source_height) == (width, height) {
        pixels
    } else {
        let input = Image::from_vec_u8(source_width, source_height, pixels, PixelType::U8x4)?;
        resize(input, width, height, fit)?
    };
    let fd = rustix::fs::memfd_create(c"kaleidux-still", rustix::fs::MemfdFlags::CLOEXEC)?;
    let mut file = File::from(fd);
    file.write_all(&pixels)
        .context("Writing Wayland image buffer")?;
    drop(pixels);
    #[cfg(all(target_os = "linux", target_env = "gnu"))]
    {
        // Once the pixels are in the memfd, return free decode pages that
        // glibc would otherwise keep in its heap for the next allocation.
        // SAFETY: malloc_trim takes a byte count and accesses no Rust object.
        unsafe { libc::malloc_trim(0) };
    }
    Ok(file)
}

fn resize(input: Image<'_>, width: u32, height: u32, fit: Fit) -> Result<Vec<u8>> {
    let (source_width, source_height) = (input.width(), input.height());
    let source_aspect = u64::from(source_width) * u64::from(height);
    let target_aspect = u64::from(source_height) * u64::from(width);
    let (fit_width, fit_height) = match fit {
        Fit::Contain if source_aspect > target_aspect => {
            (width, (source_height * width / source_width).max(1))
        }
        Fit::Contain => ((source_width * height / source_height).max(1), height),
        Fit::Cover | Fit::Stretch => (width, height),
    };
    let mut options = ResizeOptions::new()
        .resize_alg(ResizeAlg::Convolution(FilterType::Bilinear))
        .use_alpha(false);
    if matches!(fit, Fit::Cover) {
        options = options.fit_into_destination(None);
    }
    let mut scaled = Image::new(fit_width, fit_height, PixelType::U8x4);
    Resizer::new().resize(&input, &mut scaled, &options)?;
    if (fit_width, fit_height) == (width, height) {
        return Ok(scaled.into_vec());
    }
    drop(input);
    let stride = width as usize * 4;
    let x = (width - fit_width) as usize / 2 * 4;
    let y = (height - fit_height) as usize / 2;
    let mut canvas = vec![0; stride * height as usize];
    for (row, source) in scaled
        .buffer()
        .chunks_exact(fit_width as usize * 4)
        .enumerate()
    {
        let start = (y + row) * stride + x;
        canvas[start..start + source.len()].copy_from_slice(source);
    }
    Ok(canvas)
}
