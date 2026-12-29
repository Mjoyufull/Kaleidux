use super::vec;
use anima::render::{
    FrameInfo,
    scenescript::{CursorEventInput, CursorEventKind, LayerSeed, ScriptField},
};
use glam::Vec3;
use serde_json::Value;

#[derive(Default)]
pub(super) struct Pointer {
    pub(super) layers: Vec<LayerSeed>,
    pub(super) canvas: [f32; 2],
    hover: Option<i64>,
    pressed: Option<i64>,
    last: [f32; 2],
    down: bool,
}

impl Pointer {
    pub(super) fn new(layers: Vec<LayerSeed>, canvas: [f32; 2]) -> Self {
        Self {
            layers,
            canvas,
            ..Self::default()
        }
    }
    pub(super) fn update(&mut self, id: i64, field: ScriptField, value: &Value) {
        let Some(layer) = self.layers.iter_mut().find(|layer| layer.id == id) else {
            return;
        };
        match field {
            ScriptField::Visible => layer.visible = value != false,
            ScriptField::Origin => layer.origin = vec(value, Vec3::ZERO).to_array(),
            ScriptField::Scale => layer.scale = vec(value, Vec3::ONE).to_array(),
            _ => {}
        }
    }

    pub(super) fn world(&self, frame: &FrameInfo) -> [f32; 2] {
        let width = frame.width as f32;
        let height = frame.height as f32;
        let scale = (width / self.canvas[0]).max(height / self.canvas[1]);
        [
            self.canvas[0] * 0.5 + (frame.mouse[0] - width * 0.5) / scale,
            self.canvas[1] * 0.5 + (height * 0.5 - frame.mouse[1]) / scale,
        ]
    }

    pub(super) fn events(&mut self, frame: &FrameInfo, world: [f32; 2]) -> Vec<CursorEventInput> {
        if self.layers.is_empty() {
            return Vec::new();
        }
        let [x, y] = frame.mouse;
        let screen = [x / frame.width as f32, y / frame.height as f32];
        let mut events = Vec::new();
        let mut hovered = None;
        for layer in self.layers.iter().rev() {
            let local = [world[0] - layer.origin[0], world[1] - layer.origin[1]];
            let hit = layer.visible
                && x >= 0.0
                && y >= 0.0
                && (0..2).all(|axis| {
                    local[axis].abs() <= (layer.size[axis] * layer.scale[axis]).abs() * 0.5
                });
            let mut send = |kind| {
                events.push(CursorEventInput {
                    layer_id: layer.id,
                    kind,
                    world_pos: world,
                    screen_pos: screen,
                    local_pos: local,
                })
            };
            if hit && hovered.is_none() {
                hovered = Some(layer.id);
                if self.hover != hovered {
                    send(CursorEventKind::Enter);
                }
                if self.last != frame.mouse {
                    send(CursorEventKind::Move);
                }
                if frame.mouse_down && !self.down {
                    self.pressed = hovered;
                    send(CursorEventKind::Down);
                }
            } else if self.hover == Some(layer.id) {
                send(CursorEventKind::Leave);
            }
            if !frame.mouse_down && self.pressed == Some(layer.id) {
                send(CursorEventKind::Up);
                if hovered == self.pressed {
                    send(CursorEventKind::Click);
                }
                self.pressed = None;
            }
        }
        self.hover = hovered;
        self.last = frame.mouse;
        self.down = frame.mouse_down;
        events
    }
}
