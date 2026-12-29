use std::path::PathBuf;

use anyhow::{Context, Result};
use clap::Parser;

mod image_buffer;
mod wayland;

#[derive(Parser)]
#[command(version, about)]
struct Args {
    /// PNG, JPEG, WebP, BMP, or QOI image.
    image: PathBuf,
    /// Wayland output name. Repeat to select multiple outputs.
    #[arg(short, long)]
    output: Vec<String>,
    /// How the image fits each output.
    #[arg(long, value_enum, default_value_t = image_buffer::Fit::Cover)]
    fit: image_buffer::Fit,
}

fn main() -> Result<()> {
    let args = Args::parse();
    std::fs::File::open(&args.image)
        .with_context(|| format!("Opening {}", args.image.display()))?;
    wayland::run(args)
}
