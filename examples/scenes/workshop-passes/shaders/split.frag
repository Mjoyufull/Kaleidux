uniform sampler2D g_Texture0;
varying vec2 v_TexCoord;
void main() {
    gl_FragColor = texture2D(g_Texture0, v_TexCoord) * vec4(0.0, 1.0, 1.0, 1.0);
}
