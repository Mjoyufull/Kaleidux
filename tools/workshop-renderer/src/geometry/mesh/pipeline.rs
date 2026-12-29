use super::super::material::Material;
use super::{Mesh, Model};
use anima::render::gl::Program;
use anyhow::Result;
use glam::Mat4;
use glow::HasContext;

pub(in crate::geometry) struct Pipeline {
    program: Program,
    vao: glow::VertexArray,
    vertices: glow::Buffer,
    indices: glow::Buffer,
}

impl Pipeline {
    pub(in crate::geometry) fn new(gl: &glow::Context) -> Result<Self> {
        let program = Program::new(
            gl,
            include_str!("../mesh.vert"),
            include_str!("../mesh.frag"),
        )?;
        // SAFETY: the helper has a current GLES3 context. Layout matches the
        // eighteen f32 values packed per vertex by Mesh::read.
        unsafe {
            let vao = gl.create_vertex_array().map_err(anyhow::Error::msg)?;
            let vertices = gl.create_buffer().map_err(anyhow::Error::msg)?;
            let indices = gl.create_buffer().map_err(anyhow::Error::msg)?;
            gl.bind_vertex_array(Some(vao));
            gl.bind_buffer(glow::ARRAY_BUFFER, Some(vertices));
            gl.bind_buffer(glow::ELEMENT_ARRAY_BUFFER, Some(indices));
            for (slot, count, offset) in [
                (0, 3, 0),
                (1, 3, 12),
                (2, 2, 24),
                (3, 4, 40),
                (4, 4, 56),
                (5, 4, 24),
            ] {
                gl.enable_vertex_attrib_array(slot);
                gl.vertex_attrib_pointer_f32(slot, count, glow::FLOAT, false, 72, offset);
            }
            gl.bind_vertex_array(None);
            Ok(Self {
                program,
                vao,
                vertices,
                indices,
            })
        }
    }

    pub(in crate::geometry) fn begin(&mut self, gl: &glow::Context, width: i32, height: i32) {
        self.program.bind(gl);
        self.program.set_i32(gl, "albedo", 0);
        // SAFETY: the helper owns the default framebuffer with a depth attachment.
        unsafe {
            gl.bind_framebuffer(glow::FRAMEBUFFER, None);
            gl.viewport(0, 0, width, height);
            gl.enable(glow::DEPTH_TEST);
            gl.depth_mask(true);
            gl.clear(glow::DEPTH_BUFFER_BIT);
            gl.depth_func(glow::LEQUAL);
            gl.enable(glow::BLEND);
            gl.blend_func(glow::SRC_ALPHA, glow::ONE_MINUS_SRC_ALPHA);
            gl.bind_vertex_array(Some(self.vao));
            gl.bind_buffer(glow::ARRAY_BUFFER, Some(self.vertices));
            gl.active_texture(glow::TEXTURE0);
        }
    }

    pub(in crate::geometry) fn draw(
        &mut self,
        gl: &glow::Context,
        mesh: &Mesh,
        material: &mut Material,
        projection: Mat4,
        time: f32,
        model: &Model,
    ) {
        let mvp = projection * model.transform;
        let custom = material.program.is_some();
        let program = material.program.as_mut().unwrap_or(&mut self.program);
        program.bind(gl);
        program.set_f32(gl, "g_Time", time % 432000.0);
        program.set_vec3(gl, "g_Color", model.tint[0], model.tint[1], model.tint[2]);
        program.set_vec4(gl, "g_Color4", model.tint);
        program.set_vec4(gl, "tint", model.tint);
        program.set_f32(gl, "flatLight", if model.flat { 1.0 } else { 0.0 });
        if let Some(constants) = material.constants.as_object() {
            for (name, value) in constants {
                if let Some(number) = value.as_f64() {
                    program.set_f32(gl, name, number as f32);
                } else {
                    let [x, y, z] = anima::render::scenescript::prop_vec3(value, [0.0; 3]);
                    program.set_vec3(gl, name, x, y, z);
                }
            }
        }
        // SAFETY: Mesh::read checked every index and both buffers are bound.
        unsafe {
            if model.flat {
                gl.disable(glow::DEPTH_TEST);
                gl.clear(glow::DEPTH_BUFFER_BIT);
            } else {
                gl.enable(glow::DEPTH_TEST);
            }
            gl.uniform_matrix_4_f32_slice(
                program.uniform(gl, "mvp").as_ref(),
                false,
                &mvp.to_cols_array(),
            );
            gl.uniform_matrix_4_f32_slice(
                program.uniform(gl, "world").as_ref(),
                false,
                &model.transform.to_cols_array(),
            );
            gl.uniform_matrix_4_f32_slice(
                program.uniform(gl, "g_ModelViewProjectionMatrix").as_ref(),
                false,
                &mvp.to_cols_array(),
            );
            gl.uniform_matrix_4_f32_slice(
                program.uniform(gl, "g_ModelMatrix").as_ref(),
                false,
                &model.transform.to_cols_array(),
            );
            for (name, matrix) in [
                ("g_ViewProjectionMatrix", projection),
                ("g_ModelMatrixInverse", model.transform.inverse()),
                ("g_ModelViewProjectionMatrixInverse", mvp.inverse()),
            ] {
                if let Some(loc) = program.uniform(gl, name)
                    && matrix.is_finite()
                {
                    gl.uniform_matrix_4_f32_slice(Some(&loc), false, &matrix.to_cols_array());
                }
            }
            for (unit, &(texture, width, height)) in material.textures.iter().enumerate() {
                gl.active_texture(glow::TEXTURE0 + unit as u32);
                gl.bind_texture(glow::TEXTURE_2D, Some(texture));
                if custom {
                    let w = width as f32;
                    let h = height as f32;
                    program.set_i32(gl, &format!("g_Texture{unit}"), unit as i32);
                    program.set_vec4(gl, &format!("g_Texture{unit}Resolution"), [w, h, w, h]);
                    program.set_vec4(
                        gl,
                        &format!("g_Texture{unit}Texel"),
                        [1.0 / w, 1.0 / h, w, h],
                    );
                }
            }
            gl.buffer_data_u8_slice(
                glow::ARRAY_BUFFER,
                bytemuck::cast_slice(&mesh.vertices),
                glow::STREAM_DRAW,
            );
            gl.buffer_data_u8_slice(
                glow::ELEMENT_ARRAY_BUFFER,
                bytemuck::cast_slice(&mesh.indices),
                glow::STREAM_DRAW,
            );
            gl.draw_elements(
                glow::TRIANGLES,
                mesh.indices.len() as i32,
                glow::UNSIGNED_INT,
                0,
            );
        }
    }

    pub(in crate::geometry) fn end(&self, gl: &glow::Context) {
        // SAFETY: restore the state used by the next scene frame.
        unsafe {
            gl.bind_vertex_array(None);
            gl.bind_buffer(glow::ARRAY_BUFFER, None);
            for unit in 0..10 {
                gl.active_texture(glow::TEXTURE0 + unit);
                gl.bind_texture(glow::TEXTURE_2D, None);
            }
            gl.active_texture(glow::TEXTURE0);
            gl.disable(glow::DEPTH_TEST);
            gl.disable(glow::BLEND);
            gl.use_program(None);
        }
    }

    pub(in crate::geometry) fn destroy(self, gl: &glow::Context) {
        self.program.destroy(gl);
        // SAFETY: these objects were created in the current context.
        unsafe {
            gl.delete_vertex_array(self.vao);
            gl.delete_buffer(self.vertices);
            gl.delete_buffer(self.indices);
        }
    }
}
