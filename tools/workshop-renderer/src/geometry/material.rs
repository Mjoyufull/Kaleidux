use anima::{
    pkg::PackageFs,
    render::{gl::Program, we_effect::TextureCache},
};
use anyhow::{Context, Result};
use serde_json::Value;

pub(super) struct Material {
    pub(super) program: Option<Program>,
    pub(super) textures: Vec<(glow::Texture, u32, u32)>,
    pub(super) constants: Value,
}

impl Material {
    pub(super) fn load(
        gl: &glow::Context,
        pkg: &PackageFs,
        cache: &mut TextureCache,
        name: &str,
    ) -> Result<Self> {
        let mut program = None;
        let mut constants = Value::Null;
        let mut names = vec![name];
        let definition;
        if name.ends_with(".json") {
            definition = serde_json::from_str::<Value>(&pkg.read_to_string(name)?)?;
            let pass = &definition["passes"][0];
            names = pass["textures"]
                .as_array()
                .into_iter()
                .flatten()
                .take(10)
                .map(|slot| slot.as_str().unwrap_or_default())
                .collect();
            if names.is_empty() {
                names.push("util/white");
            }
            constants = pass["constantshadervalues"].clone();
            if let Some(shader) = pass["shader"].as_str()
                && pkg.exists(&format!("shaders/{shader}.vert"))
                && pkg.exists(&format!("shaders/{shader}.frag"))
            {
                let vertex = pkg.read_to_string(&format!("shaders/{shader}.vert"))?;
                let fragment = pkg.read_to_string(&format!("shaders/{shader}.frag"))?;
                match Program::new(
                    gl,
                    &shader_source(&vertex, true),
                    &shader_source(&fragment, false),
                ) {
                    Ok(compiled) => program = Some(compiled),
                    Err(error) => eprintln!("[WORKSHOP] model shader {shader}: {error}"),
                }
            }
        }
        let textures = names
            .into_iter()
            .map(|name| {
                let name = if name.is_empty() { "util/white" } else { name };
                cache
                    .get(gl, pkg, name)
                    .with_context(|| format!("Missing model texture {name}"))
            })
            .collect::<Result<Vec<_>>>();
        let textures = match textures {
            Ok(textures) => textures,
            Err(error) => {
                if let Some(program) = program {
                    program.destroy(gl);
                }
                return Err(error);
            }
        };
        Ok(Self {
            program,
            textures,
            constants,
        })
    }

    pub(super) fn destroy(self, gl: &glow::Context) {
        if let Some(program) = self.program {
            program.destroy(gl);
        }
    }
}

fn shader_source(source: &str, vertex: bool) -> String {
    let mut result = String::from("#version 300 es\nprecision highp float;\n");
    result.push_str(
        "#define mul(a,b) ((b)*(a))\n#define texSample2D texture\n#define texture2D texture\n",
    );
    if vertex {
        result.push_str("#define varying out\n");
    } else {
        result.push_str("#define varying in\nout vec4 pixel;\n#define gl_FragColor pixel\n");
    }
    for line in source.lines() {
        let trimmed = line.trim();
        if trimmed.starts_with("#version") || trimmed == "#include \"common.h\"" {
            continue;
        }
        if vertex && trimmed.starts_with("attribute ") {
            let slot = match trimmed
                .split_whitespace()
                .nth(2)
                .map(|s| s.trim_end_matches(';'))
            {
                Some("a_Position") => 0,
                Some("a_Normal") => 1,
                Some("a_TexCoord") => 2,
                Some("a_Color") => 3,
                Some("a_Tangent4") => 4,
                Some("a_TexCoordVec4") => 5,
                _ => continue,
            };
            result.push_str(&format!(
                "layout(location = {slot}) in {}\n",
                &trimmed[10..]
            ));
        } else {
            result.push_str(line);
            result.push('\n');
        }
    }
    result
}
