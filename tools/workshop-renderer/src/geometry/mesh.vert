#version 300 es
precision highp float;
layout(location = 0) in vec3 position;
layout(location = 1) in vec3 normal;
layout(location = 2) in vec2 uv;
layout(location = 3) in vec4 color;
uniform mat4 mvp;
uniform mat4 world;
out vec2 texcoord;
out vec4 vertexColor;
out vec3 surfaceNormal;
void main() {
    gl_Position = mvp * vec4(position, 1.0);
    surfaceNormal = mat3(world) * normal;
    texcoord = uv;
    vertexColor = color;
}
