//! Use Anima's skeleton and animation evaluator while retaining the authored
//! Z coordinate and normals that its 2D puppet vertex format discards.

use super::Mesh;
use anima::{
    pkg::PackageFs,
    render::we_model::{ParsedMdl, PuppetAnimLayer, parse_mdl},
};
use anyhow::{Context, Result, ensure};
use serde_json::Value;

pub(super) struct Animation {
    model: ParsedMdl,
    layers: Vec<PuppetAnimLayer>,
    last_time: f32,
}

impl Animation {
    fn new(model: ParsedMdl, object: &Value) -> Self {
        let layers = object["animationlayers"]
            .as_array()
            .into_iter()
            .flatten()
            .enumerate()
            .map(|(scene_idx, layer)| PuppetAnimLayer {
                scene_idx,
                id: layer["id"].as_i64(),
                name: layer["name"].as_str().unwrap_or_default().into(),
                anim_id: layer["animation"]
                    .as_u64()
                    .and_then(|id| u32::try_from(id).ok()),
                visible: layer["visible"] != false,
                rate: layer["rate"].as_f64().unwrap_or(1.0) as f32,
                blend: layer["blend"].as_f64().unwrap_or(1.0) as f32,
                additive: layer["additive"] == true,
                playing: layer["startpaused"] != true,
                frame: 0.0,
                mirror_reverse: false,
            })
            .collect();
        Self {
            model,
            layers,
            last_time: 0.0,
        }
    }

    pub(super) fn advance(&mut self, vertices: &mut [f32], time: f32) {
        if time == self.last_time {
            return;
        }
        self.model
            .advance_layers((time - self.last_time).max(0.0), &mut self.layers);
        self.last_time = time;
        let posed = self.model.evaluate_vertices(time, &self.layers);
        for (row, vertex) in vertices.as_chunks_mut::<18>().0.iter_mut().zip(posed) {
            row[..2].copy_from_slice(&vertex.pos);
            row[13] = vertex.alpha;
        }
    }
}

pub(super) fn load(
    pkg: &PackageFs,
    path: &str,
    object: &Value,
    asset: &Value,
) -> Result<Option<Mesh>> {
    let bytes = pkg.read(path)?;
    let Some(parsed) = parse_mdl(&bytes) else {
        return Ok(None);
    };
    let material = asset["material"]
        .as_str()
        .or(parsed.material.as_deref())
        .unwrap_or_default();
    let offset = vertex_block(&bytes, &parsed).context("Missing Workshop vertex block")?;
    let data = &bytes[offset..];
    let count = u32::from_le_bytes(data[..4].try_into()?) as usize;
    let data = data.get(4..4 + count).context("Truncated model vertices")?;
    let stride = count / parsed.raw_vertices.len().max(1);
    ensure!(
        stride >= 20 && stride * parsed.raw_vertices.len() == count,
        "Invalid MDLV stride"
    );
    let mut vertices = Vec::with_capacity(parsed.raw_vertices.len() * 18);
    for (vertex, row) in parsed.vertices.iter().zip(data.chunks_exact(stride)) {
        let read = |i: usize| f32::from_le_bytes(row[i..i + 4].try_into().unwrap());
        let normal = if matches!(stride, 32 | 48 | 56 | 80) {
            [read(12), read(16), read(20)]
        } else {
            [0.0, 0.0, 1.0]
        };
        vertices.extend([vertex.pos[0], vertex.pos[1], read(8)]);
        vertices.extend(normal);
        vertices.extend(vertex.uv);
        vertices.extend([0.0, 0.0, 1.0, 1.0, 1.0, vertex.alpha]);
        vertices.extend([1.0, 0.0, 0.0, 1.0]);
    }
    ensure!(
        vertices.iter().all(|v| v.is_finite()),
        "Invalid MDLV component"
    );
    let indices = parsed.indices.iter().map(|i| u32::from(*i)).collect();
    let material = material.to_owned();
    let animation = parsed
        .has_animations()
        .then(|| Box::new(Animation::new(parsed, object)));
    Ok(Some(Mesh {
        vertices,
        indices,
        material,
        animation,
    }))
}

fn vertex_block(bytes: &[u8], parsed: &ParsedMdl) -> Option<usize> {
    let material = parsed.material.as_deref()?.as_bytes();
    let at = bytes.windows(material.len()).position(|w| w == material)?;
    let start = at + material.len() + 1;
    let tail = bytes.get(start..)?;
    let marker = tail.windows(5).position(|w| {
        w[0] == 0 && w[2..] == [0, 0x80, 1] && matches!(w[1], 9 | 13 | 15 | 17 | 19 | 21 | 23)
    });
    if let Some(offset) = marker {
        return Some(start + offset + 5);
    }
    match bytes.get(4..8)? {
        b"0013" => Some(start + 4),
        b"0014" | b"0015" | b"0016" => Some(start + 8),
        _ => None,
    }
}
