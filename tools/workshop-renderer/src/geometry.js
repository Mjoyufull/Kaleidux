// Model and property bindings share a SceneScripts context. Publish mesh
// snapshots only when a model, its transform or its lifetime changes.
if (!thisScene.createModelData) {
    globalThis.IModelData = Object.freeze({
        POSITION: "position", NORMAL: "normal", TANGENT_SIGNED: "tangent",
        UV: "uv", UV_VEC4: "uv4", COLOR: "color"
    });
    const models = new Set();
    const layers = new Map();
    const widths = { position: 3, normal: 3, tangent: 4, uv: 2, uv4: 4, color: 4 };
    const create = thisScene.createLayer.bind(thisScene);
    const sort = thisScene.sortLayer.bind(thisScene);
    thisScene.sortLayer = (layer, index) => {
        if (!sort(layer, index)) return false;
        localStorage.set("__kld_order", thisScene.enumerateLayers().map(item => item.id));
        return true;
    };
    const valid = engine.isObjectValid;
    engine.isObjectValid = object => models.has(object) || valid(object);
    function shape(config, previous, replace) {
        const value = Object.assign({}, previous, config);
        const format = value.vertexFormat;
        const order = ["position", "normal", "tangent", "uv", "uv4", "color"];
        if (!Array.isArray(format) || format[0] !== "position" ||
            format.some((flag, i) => order.indexOf(flag) < 0 ||
                (i && order.indexOf(format[i - 1]) >= order.indexOf(flag))) ||
            (format.includes("uv") && format.includes("uv4")))
            throw new TypeError("Invalid model vertex format");
        const stride = format.reduce((sum, flag) => sum + widths[flag], 0);
        if (!stride || !(value.vertexBuffer instanceof Float32Array) ||
            value.vertexBuffer.length > 4000000 || value.vertexBuffer.length % stride)
            throw new TypeError("Expected whole Float32Array vertices");
        const indices = value.indexBuffer;
        if (indices && (!(indices instanceof Uint16Array || indices instanceof Uint32Array) ||
            indices.length > 3000000))
            throw new TypeError("Expected unsigned model indices");
        if (!replace && (!previous || config.vertexFormat || config.material ||
            (config.vertexBuffer && !previous.isVertexBufferDynamic) ||
            ("indexBuffer" in config && (!config.indexBuffer || !previous.isIndexBufferDynamic)) ||
            value.vertexBuffer.length > previous.capacity ||
            (indices?.constructor !== previous.indexBuffer?.constructor) ||
            (indices && indices.length > previous.indexCapacity)))
            throw new RangeError("Use replaceData to change the model layout");
        value.capacity = replace ? value.vertexBuffer.length : previous.capacity;
        value.indexCapacity = replace ? indices?.length : previous.indexCapacity;
        return value;
    }
    thisScene.createModelData = config => {
        const model = {
            shapes: [], revision: 0,
            applyData(changes) { update(changes, false); },
            replaceData(changes) { update(changes, true); }
        };
        function update(changes, replace) {
            if (!models.has(model)) throw new Error("Model destroyed");
            const list = Array.isArray(changes) ? changes : [changes];
            if (list.length > 128) throw new RangeError("Too many model shapes");
            const next = model.shapes.slice();
            for (let i = 0; i < list.length; ++i) {
                if (list[i] === null && replace) next[i] = null;
                else {
                    const current = next[i];
                    const rebuild = replace && ("vertexBuffer" in list[i] || "vertexFormat" in list[i]);
                    const base = rebuild ? { material: current?.material } : current;
                    next[i] = shape(list[i], base, replace);
                }
            }
            model.shapes = next.filter(Boolean);
            model.revision++;
        }
        models.add(model);
        update(config.shapes, true);
        return model;
    };
    thisScene.destroyModelData = model => {
        models.delete(model);
    };
    thisScene.createLayer = (config, index) => {
        const model = models.has(config) ? config : config?.model;
        if (!models.has(model)) return create(config, index);
        const layer = create({ ...config, type: "model" }, index);
        if (Number.isInteger(index)) thisScene.sortLayer(layer, index);
        layers.set(layer, { model, revision: 0 });
        return layer;
    };
    let camera = globalThis.__kld_camera;
    let selected = null;
    const cameras = () => thisScene.enumerateLayers().filter(layer => layer.kind === "camera" && layer.visible);
    thisScene.getActiveCamera = () => {
        const visible = cameras();
        if (!visible.includes(selected)) selected = null;
        return selected || visible[0] || null;
    };
    thisScene.setActiveCamera = value => {
        const layer = typeof value === "string" ? thisScene.getLayer(value) : value;
        if (value !== null && !cameras().includes(layer)) return false;
        selected = layer;
        localStorage.set("__kld_active", thisScene.getActiveCamera()?.id ?? null);
        return true;
    };
    const vector = v => [v.x, v.y, v.z];
    thisScene.getCameraTransforms = () => ({
        eye: new Vec3(...camera.eye), center: new Vec3(...camera.center),
        up: new Vec3(...camera.up), zoom: camera.zoom
    });
    thisScene.setCameraTransforms = value => {
        if (!value || typeof value !== "object") return false;
        const eye = value.eye ? vector(value.eye) : camera.eye;
        const center = value.center ? vector(value.center) : camera.center;
        const up = value.up ? vector(value.up) : camera.up;
        const zoom = value.zoom ?? camera.zoom;
        if (![...eye, ...center, ...up, zoom].every(Number.isFinite) || zoom <= 0) return false;
        camera = { eye, center, up, zoom };
        localStorage.set("__kld_camera", camera);
        return true;
    };
    let changed = false;
    let active;
    function publish() {
        const id = thisScene.getActiveCamera()?.id ?? null;
        if (active !== id) {
            active = id;
            localStorage.set("__kld_active", id);
        }
        const output = [];
        for (const [layer, state] of layers) {
            if (!valid(layer)) {
                layers.delete(layer);
                changed = true;
                continue;
            }
            const { model } = state;
            const transform = {
                id: layer.id, visible: layer.visible, alpha: layer.alpha,
                origin: vector(layer.origin), angles: vector(layer.angles),
                scale: vector(layer.scale), color: vector(layer.color)
            };
            const key = JSON.stringify(transform);
            if (state.key !== key || state.revision !== model.revision) {
                changed = true;
                state.key = key;
                state.revision = model.revision;
                state.shapes = model.shapes.map(s => ({
                    vertexFormat: s.vertexFormat, material: s.material,
                    vertexBuffer: Array.from(s.vertexBuffer),
                    indexBuffer: s.indexBuffer && Array.from(s.indexBuffer)
                }));
            }
            output.push({ ...transform, shapes: state.shapes, revision: model.revision });
        }
        if (changed) localStorage.set("__kld_geometry", output);
        changed = false;
    }
    engine.setInterval(publish, 1);
}
