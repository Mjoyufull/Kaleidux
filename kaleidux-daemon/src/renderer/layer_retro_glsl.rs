//! Maps RetroArch's combined vertex/fragment GLSL to librashader semantics.

use anyhow::{Result, anyhow, ensure};
use librashader_common::ImageFormat;
use librashader_preprocess::{ShaderParameter, ShaderSource};
use regex::Regex;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::LazyLock;

static DECLARATION: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?m)^[ \t]*(uniform|attribute|varying|COMPAT_ATTRIBUTE|COMPAT_VARYING)[ \t]+(?:(?:COMPAT_PRECISION|highp|mediump|lowp)[ \t]+)?(\w+)[ \t]+(\w+)[ \t]*;")
        .expect("valid RetroArch declaration pattern")
});
static VERSION: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^[ \t]*#version\b[^\n]*").unwrap());
static OUTPUT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?m)^[ \t]*out[ \t]+vec4[ \t]+(\w+)[ \t]*;").unwrap());
static PARAMETER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"(?m)^[ \t]*#pragma[ \t]+parameter[ \t]+(\w+)[ \t]+"([^"]*)"[ \t]+([^\s]+)[ \t]+([^\s]+)[ \t]+([^\s]+)(?:[ \t]+([^\s]+))?"#).unwrap()
});

pub(super) fn translate(source: &str, feedback_pass: Option<i32>) -> Result<ShaderSource> {
    ensure!(
        source.contains("VERTEX") && source.contains("FRAGMENT"),
        "A RetroArch GLSL pass must define vertex and fragment stages"
    );
    let mut parameters = librashader_common::map::FastHashMap::default();
    for declaration in PARAMETER.captures_iter(source) {
        let id: librashader_common::map::ShortString = declaration[1].into();
        let minimum: f32 = declaration[4].parse()?;
        let maximum: f32 = declaration[5].parse()?;
        parameters.insert(
            id.clone(),
            ShaderParameter {
                id,
                description: declaration[2].into(),
                initial: declaration[3].parse()?,
                minimum,
                maximum,
                step: declaration
                    .get(6)
                    .map(|step| step.as_str().parse())
                    .transpose()?
                    .unwrap_or((maximum - minimum) / 10.0),
            },
        );
    }
    let mut globals = BTreeMap::new();
    let mut active_parameters = BTreeMap::new();
    let mut aliases = BTreeMap::new();
    let mut varyings = BTreeMap::new();
    let mut textures = BTreeMap::new();
    let mut body = String::with_capacity(source.len());
    let mut cursor = 0;
    let source = VERSION.replace_all(source, "");
    for declaration in DECLARATION.captures_iter(&source) {
        let span = declaration.get(0).expect("declaration span");
        body.push_str(&source[cursor..span.start()]);
        cursor = span.end();
        let kind = &declaration[1];
        let ty = &declaration[2];
        let name = declaration.get(3).expect("declaration name").as_str();
        match kind {
            "varying" | "COMPAT_VARYING" => {
                let index = varyings.len();
                let location = varyings.entry(name).or_insert(index);
                write!(body, "layout(location={location}) KLD_VARYING {ty} {name};")?;
            }
            "attribute" | "COMPAT_ATTRIBUTE" => match name {
                "VertexCoord" => {
                    body.push_str("layout(location=0) in vec4 KldPosition;");
                    write!(
                        body,
                        "\n#define {name} {}",
                        cast_vector("KldPosition", ty, true)?
                    )?;
                }
                "TexCoord" => {
                    body.push_str("layout(location=1) in vec2 KldTexCoord;");
                    write!(
                        body,
                        "\n#define {name} {}",
                        cast_vector("KldTexCoord", ty, false)?
                    )?;
                }
                "Color" | "COLOR" => write!(body, "const {ty} {name} = {ty}(1.0);")?,
                _ => return Err(anyhow!("Unsupported RetroArch vertex attribute {name}")),
            },
            "uniform" if ty == "sampler2D" => {
                let semantic = texture_semantic(name, feedback_pass)?;
                let index = textures.len() + 1;
                let binding = textures.entry(semantic.clone()).or_insert(index);
                write!(
                    body,
                    "layout(set=0,binding={binding}) uniform sampler2D {semantic};"
                )?;
                if semantic != name {
                    write!(body, "\n#define {name} {semantic}")?;
                }
            }
            "uniform"
                if [
                    "MVPMatrix",
                    "InputSize",
                    "TextureSize",
                    "OutputSize",
                    "FrameCount",
                    "FrameDirection",
                    "OrigInputSize",
                    "OrigTextureSize",
                    "FeedbackInputSize",
                    "FeedbackTextureSize",
                    "rubyInputSize",
                    "rubyTextureSize",
                    "rubyOutputSize",
                ]
                .contains(&name) =>
            {
                let (semantic, member_type, suffix) = match name {
                    "MVPMatrix" => ("MVP".into(), "mat4", ""),
                    "FrameCount" => ("FrameCount".into(), "uint", ""),
                    "FrameDirection" => ("FrameDirection".into(), "int", ""),
                    size => {
                        let semantic = size_semantic(size, feedback_pass)?;
                        (semantic, "vec4", ".xy")
                    }
                };
                globals.insert(semantic.clone(), member_type);
                aliases.insert(name, format!("{ty}({semantic}{suffix})"));
            }
            "uniform" if parameters.contains_key(name) => {
                ensure!(ty == "float", "Unsupported RetroArch parameter type {ty}");
                active_parameters.insert(name, "float");
            }
            "uniform" => body.push_str(span.as_str()),
            _ => unreachable!("declaration pattern"),
        }
        body.push('\n');
    }
    body.push_str(&source[cursor..]);
    let explicit_output = OUTPUT.is_match(&body);
    let body = OUTPUT.replace_all(&body, "layout(location=0) out vec4 $1;");
    let mut prelude = String::from("#define texture2D texture\n");
    if !active_parameters.is_empty() {
        prelude.push_str("#define PARAMETER_UNIFORM 1\n");
    }
    if !globals.is_empty() || !active_parameters.is_empty() {
        prelude.push_str("layout(std140,set=0,binding=0) uniform KldRetroUniforms {\n");
        for (member, ty) in globals {
            writeln!(prelude, "    {ty} {member};")?;
        }
        for (name, ty) in active_parameters {
            writeln!(prelude, "    {ty} {name};")?;
        }
        prelude.push_str("};\n");
    }
    for (name, expression) in aliases {
        writeln!(prelude, "#define {name} {expression}")?;
    }
    let output = if explicit_output {
        ""
    } else {
        "layout(location=0) out vec4 KldFragmentColor;\n#define gl_FragColor KldFragmentColor\n"
    };
    Ok(ShaderSource {
        vertex: format!("#version 450\n#define VERTEX 1\n#define KLD_VARYING out\n{prelude}{body}"),
        fragment: format!(
            "#version 450\n#define FRAGMENT 1\n#define KLD_VARYING in\n{output}{prelude}{body}"
        ),
        name: None,
        parameters,
        format: ImageFormat::Unknown,
    })
}

fn cast_vector(input: &str, ty: &str, position: bool) -> Result<String> {
    Ok(match (ty, position) {
        ("vec4", true) | ("vec2", false) => input.into(),
        ("vec2", true) => format!("{input}.xy"),
        ("vec4", false) => format!("vec4({input}, 0.0, 1.0)"),
        _ => return Err(anyhow!("Unsupported RetroArch vertex input type {ty}")),
    })
}

fn texture_semantic(name: &str, feedback_pass: Option<i32>) -> Result<String> {
    let name = match name {
        "Texture" | "rubyTexture" => "Source",
        "OrigTexture" => "Original",
        "PrevTexture" => "OriginalHistory1",
        "FeedbackTexture" => {
            let pass = feedback_pass
                .ok_or_else(|| anyhow!("FeedbackTexture requires feedback_pass in the preset"))?;
            return Ok(format!("PassFeedback{pass}"));
        }
        other => other,
    };
    if let Some(index) = name
        .strip_prefix("Pass")
        .and_then(|tail| tail.strip_suffix("Texture"))
        && let Ok(index) = index.parse::<usize>()
        && index > 0
    {
        return Ok(format!("PassOutput{}", index - 1));
    }
    Ok(name.into())
}

fn size_semantic(name: &str, feedback_pass: Option<i32>) -> Result<String> {
    Ok(match name {
        "OutputSize" | "rubyOutputSize" => "OutputSize".into(),
        "OrigInputSize" | "OrigTextureSize" => "OriginalSize".into(),
        "FeedbackInputSize" | "FeedbackTextureSize" => {
            format!(
                "{}Size",
                texture_semantic("FeedbackTexture", feedback_pass)?
            )
        }
        _ => "SourceSize".into(),
    })
}
