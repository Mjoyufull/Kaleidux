#version 300 es
precision highp float;
uniform sampler2D albedo;
uniform vec4 tint;
uniform float flatLight;
in vec2 texcoord;
in vec4 vertexColor;
in vec3 surfaceNormal;
out vec4 pixel;
void main() {
    pixel = texture(albedo, texcoord) * vertexColor * tint;
    if (pixel.a <= 0.001) discard;
    vec3 n = surfaceNormal * inversesqrt(max(dot(surfaceNormal, surfaceNormal), 0.0001));
    float diffuse = 0.45 + 0.55 * max(dot(n, normalize(vec3(0.3, 0.5, 1.0))), 0.0);
    pixel.rgb *= mix(diffuse, 1.0, flatLight);
}
