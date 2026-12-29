// The scene renderer owns text, images, effects, audio and video. Keep its
// layer handles local and address them with the IDs from the model host.
const created = new Map();
const layerFor = id => created.get(id) || thisScene.getLayer(id);

export function applyUserProperties(changed) {
    if (!changed.__kld_updates) return;
    for (const [id, field, value] of JSON.parse(changed.__kld_updates)) {
        if (field === "create") {
            const parent = layerFor(value.parent);
            created.set(id, thisScene.createLayer({ ...value, parent }));
            continue;
        }
        const layer = layerFor(id);
        if (!layer) continue;
        if (field === "destroy") {
            thisScene.destroyLayer(layer);
            created.delete(id);
        } else if (field === "sort") {
            thisScene.sortLayer(layer, value);
        } else if (field === "effect") {
            const effect = layer.getEffect(value[0]);
            if (effect) effect.visible = value[1];
        } else if (field === "sound") {
            const sound = layer.getSound();
            if (value.action === "pause") sound.pause();
            if (value.action === "play") sound.play();
            if (value.action === "stop") sound.stop();
        } else if (field === "video") {
            const video = layer.getVideoTexture();
            if (value.seek != null) video.setCurrentTime(value.seek);
            video.setPlaybackRate(value.rate);
            if (value.playing) video.play();
            else video.pause();
        } else if (field === "color" || field === "origin" || field === "scale" || field === "angles") {
            layer[field] = new Vec3(...value);
        } else {
            layer[field] = value;
        }
    }
}
