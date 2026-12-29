//! Pull-driven Workshop scene renderer for Kaleidux's canvas transport.

use anima::render::{FrameInfo, Renderer, scene::SceneRenderer};
use anyhow::{Context, Result, ensure};
use glow::HasContext;
use serde::Deserialize;
use std::io::{self, BufRead, BufReader, Read, Write};
use std::path::{Path, PathBuf};
use std::time::Instant;

mod compat;
mod egl;
mod geometry;
mod storage;

#[derive(Default, Deserialize)]
struct Inputs {
    pointer: Option<[f32; 4]>,
    pointer_active: Option<bool>,
    #[serde(default)]
    pointer_edges: Vec<[f32; 4]>,
    audio: Option<Vec<f32>>,
    volume: Option<u8>,
    #[serde(default)]
    properties: serde_json::Map<String, serde_json::Value>,
}

fn main() -> Result<()> {
    let [path, width, height, volume] = std::env::args_os()
        .skip(1)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| anyhow::anyhow!("Expected scene-path width height volume"))?;
    let path = PathBuf::from(path).canonicalize()?;
    let width = width.to_str().context("Missing width")?.parse::<i32>()?;
    let height = height.to_str().context("Missing height")?.parse::<i32>()?;
    let volume = volume.to_str().context("Missing volume")?.parse::<u8>()?;
    ensure!(
        (1..=4096).contains(&width) && (1..=4096).contains(&height),
        "Invalid scene canvas size"
    );
    let root = path.parent().context("Missing scene directory")?;
    let mut project = read_project(root)?;
    let mut prepared = compat::prepare(&path, &mut project)?;
    let mut storage = prepared.storage.take();
    let display = egl::Offscreen::new(width as u32, height as u32)?;
    let gl = &display.gl;
    let mut scene = SceneRenderer::new(
        gl,
        &prepared.root,
        &prepared.entry,
        width,
        height,
        "auto-safe",
        project.as_ref(),
    )?;
    scene.set_persist_storage(storage.is_some());
    let diagnostics = scene.diagnostics();
    eprintln!(
        "[WORKSHOP] objects={} effects={} cameras={} puppets={} scripts={} script_failures={}",
        diagnostics.objects,
        diagnostics.effects_loaded,
        diagnostics.cameras,
        diagnostics.puppets,
        diagnostics.script_bindings,
        diagnostics.script_failures
    );
    for error in diagnostics
        .shader_failures
        .iter()
        .chain(&diagnostics.script_errors)
    {
        eprintln!("[WORKSHOP] {error}");
    }
    scene.set_paused(true);
    scene.set_volume(f32::from(volume.min(100)) / 100.0);
    let media = (scene.uses_media()
        || prepared
            .geometry
            .as_ref()
            .is_some_and(geometry::Geometry::uses_media))
    .then(|| anima::media::MediaTracker::spawn(true));
    let result = serve(
        &mut scene,
        gl,
        width,
        height,
        media.as_ref(),
        &mut prepared.geometry,
        &mut storage,
    );
    if let Some(media) = media {
        media.stop();
    }
    scene.destroy(gl);
    if let Some(geometry) = prepared.geometry {
        geometry.destroy(gl);
    }
    if let Some(storage) = storage.as_mut() {
        storage.flush(true)?;
    }
    match result {
        Err(error)
            if error
                .downcast_ref::<io::Error>()
                .is_some_and(|error| error.kind() == io::ErrorKind::BrokenPipe) =>
        {
            Ok(())
        }
        result => result,
    }
}

fn read_project(root: &Path) -> Result<Option<serde_json::Value>> {
    let file = match std::fs::File::open(root.join("project.json")) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    };
    const LIMIT: u64 = 1024 * 1024;
    let mut data = Vec::new();
    file.take(LIMIT + 1).read_to_end(&mut data)?;
    ensure!(
        data.len() as u64 <= LIMIT,
        "Workshop metadata exceeds 1 MiB"
    );
    Ok(Some(serde_json::from_slice(&data)?))
}

fn serve(
    scene: &mut SceneRenderer,
    gl: &glow::Context,
    width: i32,
    height: i32,
    media: Option<&anima::media::MediaTracker>,
    geometry: &mut Option<geometry::Geometry>,
    storage: &mut Option<storage::Storage>,
) -> Result<()> {
    let mut input = BufReader::new(io::stdin().lock());
    let mut output = io::stdout().lock();
    let mut pixels = vec![0; width as usize * height as usize * 4];
    let mut line = Vec::with_capacity(1024);
    let mut playing = false;
    let mut active = true;
    let mut last_tick = Instant::now();
    let mut frame = FrameInfo {
        width,
        height,
        time: 0.0,
        delta: 0.0,
        frame: 0,
        paused: true,
        audio: [0.0; 4],
        spectrum: [0.0; 64],
        beat: 0.0,
        mouth: [0.0; 4],
        mouse: [-1.0; 2],
        mouse_down: false,
        scale: 1.0,
        media: None,
    };
    loop {
        line.clear();
        if input
            .by_ref()
            .take(16 * 1024 + 1)
            .read_until(b'\n', &mut line)?
            == 0
        {
            return Ok(());
        }
        ensure!(
            line.ends_with(b"\n") && line.len() <= 16 * 1024,
            "Invalid scene request length"
        );
        line.pop();
        let mut pointer_edges = Vec::new();
        match line.as_slice() {
            b"P" | b"C" => {
                playing = line == b"C";
                active |= playing;
                last_tick = Instant::now();
                scene.set_paused(!playing);
                continue;
            }
            b"R" => {}
            json => {
                let mut signals: Inputs = serde_json::from_slice(json)?;
                if let Some(geometry) = geometry {
                    geometry.apply_properties(&signals.properties);
                }
                pointer_edges = std::mem::take(&mut signals.pointer_edges);
                apply_inputs(scene, &mut frame, signals);
                active = true;
            }
        }
        frame.media = media.and_then(anima::media::MediaTracker::snapshot);
        if media.is_none() && !active {
            output.write_all(b"I")?;
            output.flush()?;
            continue;
        }
        let now = Instant::now();
        frame.delta = if playing {
            now.duration_since(last_tick).as_secs_f64()
        } else {
            0.0
        };
        frame.time += frame.delta;
        frame.paused = !playing;
        last_tick = now;
        if !pointer_edges.is_empty() {
            let current = (frame.mouse, frame.mouse_down, frame.delta);
            frame.delta = 0.0;
            for [x, y, button, _] in pointer_edges {
                frame.mouse = [x * width as f32, y * height as f32];
                frame.mouse_down = button > 0.5;
                clear_canvas(gl, width, height);
                if let Some(geometry) = geometry {
                    geometry.update(scene, &frame, storage.as_mut())?;
                }
                scene.render(gl, &frame)?;
            }
            (frame.mouse, frame.mouse_down, frame.delta) = current;
        }
        clear_canvas(gl, width, height);
        if let Some(geometry) = geometry {
            geometry.update(scene, &frame, storage.as_mut())?;
        }
        active = scene.render(gl, &frame)?;
        if let Some(geometry) = geometry {
            geometry.render(gl, &frame)?;
            active |= geometry.animated();
        }
        if let Some(storage) = storage {
            storage.flush(false)?;
        }
        // SAFETY: The current default framebuffer and readback buffer match these dimensions.
        unsafe {
            gl.bind_framebuffer(glow::FRAMEBUFFER, None);
            gl.read_pixels(
                0,
                0,
                width,
                height,
                glow::RGBA,
                glow::UNSIGNED_BYTE,
                glow::PixelPackData::Slice(Some(&mut pixels)),
            );
        }
        output.write_all(b"F")?;
        for pixel in pixels.as_chunks_mut::<4>().0 {
            pixel[3] = 255;
        }
        for row in pixels.chunks_exact(width as usize * 4).rev() {
            output.write_all(row)?;
        }
        output.flush()?;
        frame.frame = frame.frame.wrapping_add(1);
    }
}

fn clear_canvas(gl: &glow::Context, width: i32, height: i32) {
    // SAFETY: The helper owns the current EGL context and the sized framebuffer.
    unsafe {
        gl.bind_framebuffer(glow::FRAMEBUFFER, None);
        gl.viewport(0, 0, width, height);
        gl.clear_color(0.0, 0.0, 0.0, 1.0);
        gl.clear(glow::COLOR_BUFFER_BIT | glow::DEPTH_BUFFER_BIT);
    }
}

fn apply_inputs(scene: &mut SceneRenderer, frame: &mut FrameInfo, signals: Inputs) {
    if let Some([x, y, button, _]) = signals.pointer {
        frame.mouse = [x * frame.width as f32, y * frame.height as f32];
        frame.mouse_down = button > 0.5;
    }
    if signals.pointer_active == Some(false) {
        frame.mouse = [-1.0; 2];
        frame.mouse_down = false;
    }
    if let Some(audio) = signals.audio {
        frame.spectrum.fill(0.0);
        for (band, value) in frame.spectrum.iter_mut().zip(audio) {
            *band = value.clamp(0.0, 1.0);
        }
        let average = |bands: &[f32]| bands.iter().sum::<f32>() / bands.len() as f32;
        frame.audio = [
            average(&frame.spectrum[..8]),
            average(&frame.spectrum[8..32]),
            average(&frame.spectrum[32..]),
            average(&frame.spectrum),
        ];
    }
    if let Some(volume) = signals.volume {
        scene.set_volume(f32::from(volume.min(100)) / 100.0);
    }
    for (name, value) in signals.properties {
        let encoded = value
            .as_str()
            .map(str::to_owned)
            .unwrap_or_else(|| value.to_string());
        if let Err(error) = scene.set_property(&name, &encoded) {
            eprintln!("Workshop property {name:?}: {error}");
        }
    }
}
