// Installed once in the scene's QuickJS context, before the first binding.
if (!engine.animate) {
    globalThis.IEngineAnimationOptions = Object.freeze({
        EASING_LINEAR: 0, EASING_EASE_IN: 1, EASING_EASE_OUT: 2, EASING_EASE_IN_OUT: 3
    });
    const running = new WeakMap();
    const owners = new WeakMap();
    const remember = layer => {
        owners.set(layer, layer);
        if (layer.getEffectCount) {
            for (let i = 0; i < layer.getEffectCount(); i++) {
                const effect = layer.getEffect(i);
                if (effect) owners.set(effect, layer);
            }
        }
        return layer;
    };
    thisScene.enumerateLayers().forEach(remember);
    const create = thisScene.createLayer.bind(thisScene);
    thisScene.createLayer = (...args) => {
        const layer = create(...args);
        return layer && remember(layer);
    };
    engine.isObjectValid = object => {
        if (!object || typeof object !== "object") return false;
        if (object === thisScene || object === engine) return true;
        const owner = owners.get(object);
        return !!owner && thisScene.getLayer(owner.id) === owner;
    };
    engine.animate = function (target, property, from, to, options) {
        const getter = typeof target === "function";
        const read = getter ? target : () => target[property];
        const write = getter ? property : value => { target[property] = value; };
        if (arguments.length === 4) {
            options = to;
            to = from;
            from = read();
        }
        const duration = options.seconds ?? options.milliseconds / 1000;
        const delay = options.delayseconds ?? (options.delaymilliseconds ?? 0) / 1000;
        if (!Number.isFinite(duration) || duration < 0 || !Number.isFinite(delay) || delay < 0)
            throw new RangeError("Invalid animation duration or delay");
        const start = engine.runtime + delay;
        const key = getter ? property : String(property);
        if (!running.has(target)) running.set(target, new Map());
        const properties = running.get(target);
        properties.get(key)?.();
        const initial = from?.copy ? from.copy() : from;
        const end = to?.copy ? to.copy() : to;
        function interpolate(t) {
            if (typeof initial === "number") return initial + (end - initial) * t;
            const vector = initial.copy();
            for (const axis of ["x", "y", "z", "w"]) {
                if (axis in vector) vector[axis] += (end[axis] - initial[axis]) * t;
            }
            return vector;
        }
        function finish(complete) {
            if (properties.get(key) !== cancel) return;
            properties.delete(key);
            engine.clearInterval(timer);
            if (complete) options.onComplete?.();
            else options.onCancelled?.();
        }
        function cancel() { finish(false); }
        function tick() {
            if (owners.has(target) && !engine.isObjectValid(target)) return cancel();
            if (engine.runtime < start) return;
            const t = duration === 0 ? 1 : Math.min(1, (engine.runtime - start) / duration);
            let eased = t;
            switch (options.easing) {
                case 1: eased = t * t; break;
                case 2: eased = t * (2 - t); break;
                case 3: eased = t < 0.5 ? 2 * t * t : 1 - 2 * (1 - t) ** 2; break;
            }
            write(interpolate(eased));
            if (t === 1) finish(true);
        }
        const timer = engine.setInterval(tick, 1);
        properties.set(key, cancel);
        tick();
        return cancel;
    };
}
