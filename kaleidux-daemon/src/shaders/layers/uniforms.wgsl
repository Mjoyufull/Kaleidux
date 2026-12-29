// Shared layer inputs. Texture UV starts at the upper left of the output.
struct LayerFrame {
    size: vec2<f32>,
    seconds: f32,
    progress: f32,
    params: vec4<f32>,
    timing: vec4<f32>,
    pointer: vec4<f32>,
    data: vec4<f32>,
    date: vec4<f32>,
    audio: array<vec4<f32>, 16>,
    controls: array<vec4<f32>, 8>,
    cursor: vec4<f32>,
    power: vec4<f32>,
    content_rect: vec4<f32>,
    content_uv: vec4<f32>,
}

@group(0) @binding(0) var<uniform> frame: LayerFrame;

fn audio_band(index: u32) -> f32 {
    let band = min(index, 63u);
    return frame.audio[band / 4u][band % 4u];
}

fn control(index: u32) -> f32 {
    let channel = min(index, 31u);
    return frame.controls[channel / 4u][channel % 4u];
}
