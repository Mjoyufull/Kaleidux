(() => {
    "use strict";
    const audioListeners = new Set();
    const spectrum = new Array(128).fill(0);
    const mediaListeners = new Map();
    const mediaValues = new Map();
    const playback = {PLAYBACK_STOPPED: 0, PLAYBACK_PLAYING: 1, PLAYBACK_PAUSED: 2};
    window.wallpaperMediaIntegration = playback;
    for (const kind of ["Status", "Properties", "Playback", "Timeline", "Thumbnail"]) {
        const listeners = new Set();
        mediaListeners.set(kind, listeners);
        window[`wallpaperRegisterMedia${kind}Listener`] = (listener) => {
            if (typeof listener !== "function") return;
            listeners.add(listener);
            if (mediaValues.has(kind)) listener(mediaValues.get(kind));
        };
    }
    let primaryTarget = null;
    let previousTarget = null;
    let previousPointer = [0, 0, 0, 0];
    let playbackVolume = 0;

    window.wallpaperRegisterAudioListener = (listener) => {
        if (typeof listener === "function") {
            audioListeners.add(listener);
        }
    };

    function updateAudio(bands) {
        for (let i = 0; i < 64; ++i) {
            spectrum[i] = spectrum[64 + i] = bands[i] ?? 0;
        }
        for (const listener of audioListeners) {
            try {
                listener(spectrum.slice());
            } catch (error) {
                console.error(error);
            }
        }
    }

    function updatePointer(pointer) {
        const [x, y, left, right] = pointer;
        const clientX = Math.min(innerWidth - 1, x * innerWidth);
        const clientY = Math.min(innerHeight - 1, y * innerHeight);
        const target = document.elementFromPoint(clientX, clientY);
        const options = {
            clientX, clientY, bubbles: true, cancelable: true,
            buttons: (left > 0.5 ? 1 : 0) | (right > 0.5 ? 2 : 0),
            pointerId: 1, pointerType: "mouse", isPrimary: true,
        };
        if (target !== previousTarget) {
            previousTarget?.dispatchEvent(new PointerEvent("pointerout", {...options, relatedTarget: target}));
            target?.dispatchEvent(new PointerEvent("pointerover", {...options, relatedTarget: previousTarget}));
            previousTarget = target;
        }
        if (target && (x !== previousPointer[0] || y !== previousPointer[1])) {
            target.dispatchEvent(new PointerEvent("pointermove", options));
            target.dispatchEvent(new MouseEvent("mousemove", options));
        }
        for (const [index, button] of [[2, 0], [3, 2]]) {
            const down = pointer[index] > 0.5;
            if (target && down !== (previousPointer[index] > 0.5)) {
                const eventOptions = {...options, button};
                target.dispatchEvent(new PointerEvent(down ? "pointerdown" : "pointerup", eventOptions));
                target.dispatchEvent(new MouseEvent(down ? "mousedown" : "mouseup", eventOptions));
                if (!down && button === 2) {
                    target.dispatchEvent(new MouseEvent("contextmenu", eventOptions));
                }
            }
            if (button === 0 && down !== (previousPointer[index] > 0.5)) {
                if (!down && target && target === primaryTarget) {
                    target.dispatchEvent(new MouseEvent("click", {...options, button, detail: 1}));
                }
                primaryTarget = down ? target : null;
            }
        }
        previousPointer = pointer;
    }

    function leavePointer() {
        previousTarget?.dispatchEvent(new PointerEvent("pointerout", {pointerId: 1, bubbles: true}));
        primaryTarget = previousTarget = null;
        previousPointer = [0, 0, 0, 0];
    }

    function updateVolume(value) {
        playbackVolume = Math.max(0, Math.min(100, value));
        for (const media of document.querySelectorAll("audio,video")) {
            media.volume = playbackVolume / 100;
        }
    }

    document.addEventListener("loadedmetadata", ({target}) => {
        if (target instanceof HTMLMediaElement) target.volume = playbackVolume / 100;
    }, true);

    function publishMedia(kind, value) {
        mediaValues.set(kind, value);
        for (const listener of mediaListeners.get(kind)) {
            try { listener(value); } catch (error) { console.error(error); }
        }
    }

    window.__kaleiduxWallpaper = {
        directory({name, added, removed}) {
            const listener = window.wallpaperPropertyListener;
            if (removed.length) listener?.userDirectoryFilesRemoved?.(name, removed);
            if (added.length) listener?.userDirectoryFilesAddedOrChanged?.(name, added);
        },
        media({enabled, track}) {
            for (const [kind, value] of Object.entries({
                Status: {enabled},
                Properties: {title: track?.title ?? "", artist: track?.artists?.join(", ") ?? "",
                    albumTitle: track?.album ?? "", contentType: track ? "music" : ""},
                Playback: {state: playback[`PLAYBACK_${track?.state?.toUpperCase()}`] ?? playback.PLAYBACK_STOPPED},
                Timeline: {position: (track?.position_us ?? 0) / 1e6,
                    duration: (track?.duration_us ?? 0) / 1e6},
            })) {
                publishMedia(kind, value);
            }
        },
        thumbnail(value) {
            publishMedia("Thumbnail", value);
        },
        start({fps, volume, paused, properties}) {
            updateVolume(volume);
            window.wallpaperPropertyListener?.applyGeneralProperties?.({fps: {value: fps}, volume: {value: volume}});
            window.wallpaperPropertyListener?.applyUserProperties?.(properties);
            window.wallpaperPropertyListener?.setPaused?.(paused);
        },
        pause(paused) {
            window.wallpaperPropertyListener?.setPaused?.(paused);
        },
        input({audio, pointer, pointer_edges = [], pointer_active, wheel, volume, properties}) {
            if (volume !== undefined) {
                updateVolume(volume);
                window.wallpaperPropertyListener?.applyGeneralProperties?.({volume: {value: volume}});
            }
            if (properties) {
                window.wallpaperPropertyListener?.applyUserProperties?.(
                    Object.fromEntries(Object.entries(properties).map(([name, value]) => [name, {value}])),
                );
            }
            if (audio) updateAudio(audio);
            for (const edge of pointer_edges) updatePointer(edge);
            if (pointer_active === false) leavePointer();
            else if (pointer) updatePointer(pointer);
            if (wheel) {
                const [x, y, deltaY] = wheel;
                const clientX = Math.min(innerWidth - 1, x * innerWidth);
                const clientY = Math.min(innerHeight - 1, y * innerHeight);
                document.elementFromPoint(clientX, clientY)?.dispatchEvent(
                    new WheelEvent("wheel", {clientX, clientY, deltaY, bubbles: true, cancelable: true}),
                );
            }
        },
    };
})();
