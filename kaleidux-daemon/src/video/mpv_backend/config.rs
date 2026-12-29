use super::super::mpv_native::{MpvComposedVideoTarget, MpvNativeVideoTarget, MpvRenderApiRequest};
use libmpv2::MpvInitializer;
use tracing::warn;

const DEFAULT_MPV_CAPTURE_FPS: u32 = 48;
const MAX_MPV_CAPTURE_FPS: u32 = 120;
const PCI_VENDOR_AMD: u32 = 0x1002;
const PCI_VENDOR_INTEL: u32 = 0x8086;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub(super) enum MpvRenderApi {
    ComposedGl,
    NativeGlOverlayDiagnostic,
    Software,
}

impl MpvRenderApi {
    pub(super) fn is_native_gl(self) -> bool {
        self == Self::NativeGlOverlayDiagnostic
    }

    pub(super) fn is_composed_gl(self) -> bool {
        self == Self::ComposedGl
    }
}

pub(super) fn render_api(
    native_target: Option<&MpvNativeVideoTarget>,
    composed_target: Option<&MpvComposedVideoTarget>,
) -> MpvRenderApi {
    render_api_for_request(
        MpvRenderApiRequest::from_env(),
        native_target.is_some(),
        composed_target.is_some(),
    )
}

fn render_api_for_request(
    request: MpvRenderApiRequest,
    native_target_available: bool,
    composed_target_available: bool,
) -> MpvRenderApi {
    if request.enables_native_overlay() && native_target_available {
        MpvRenderApi::NativeGlOverlayDiagnostic
    } else if request.enables_composed_gl() && composed_target_available {
        MpvRenderApi::ComposedGl
    } else {
        MpvRenderApi::Software
    }
}

pub(super) fn capture_fps(max_publish_fps: Option<u32>) -> u32 {
    std::env::var("KLD_MPV_CAPTURE_FPS")
        .ok()
        .and_then(|value| value.trim().parse::<u32>().ok())
        .filter(|fps| *fps > 0)
        .or(max_publish_fps)
        .unwrap_or(DEFAULT_MPV_CAPTURE_FPS)
        .clamp(1, MAX_MPV_CAPTURE_FPS)
}

pub(super) fn normalized_render_bounds(render_size: Option<(u32, u32)>) -> Option<(u32, u32)> {
    render_size
        .filter(|(width, height)| *width > 0 && *height > 0)
        .map(|(width, height)| (width.max(1), height.max(1)))
}

fn default_hwdec_mode(adapter_vendor: Option<u32>) -> &'static str {
    match adapter_vendor {
        // Avoid auto-safe probing CUDA/NVDEC on adapters that can only use
        // VA-API. NVIDIA and unknown adapters retain mpv's broad safe probe.
        Some(PCI_VENDOR_AMD) | Some(PCI_VENDOR_INTEL) => "vaapi",
        _ => "auto-safe",
    }
}

pub(super) fn hwdec_mode(adapter_vendor: Option<u32>) -> String {
    std::env::var("KLD_MPV_HWDEC")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| default_hwdec_mode(adapter_vendor).to_string())
}

pub(super) fn apply_fast_gpu_options(
    init: &MpvInitializer,
    remote: bool,
    render_size: Option<(u32, u32)>,
) {
    // Kaleidux owns input, scripting, subtitles, and local-file discovery.
    // Disable mpv subsystems that otherwise create threads or scan adjacent
    // files despite never being used by a wallpaper render context.
    set_optional(init, "input-default-bindings", false);
    set_optional(init, "input-vo-keyboard", false);
    set_optional(init, "input-media-keys", false);
    set_optional(init, "input-cursor", false);
    set_optional(init, "load-scripts", false);
    set_optional(init, "ytdl", false);
    set_optional(init, "sub-auto", "no");
    set_optional(init, "audio-file-auto", "no");
    set_optional(init, "demuxer-thread", true);
    set_optional(init, "cache", false);
    // Local wallpapers do not benefit from mpv's large network-oriented
    // forward/backward packet caches. Keep ordinary playback bounded too.
    let max_packet_mib = if remote { 32 } else { 12 };
    set_optional(init, "demuxer-max-bytes", max_packet_mib * 1024 * 1024i64);
    set_optional(
        init,
        "demuxer-max-back-bytes",
        if remote { 4i64 * 1024 * 1024 } else { 0i64 },
    );
    set_optional(
        init,
        "demuxer-readahead-secs",
        if remote { 1.0f64 } else { 0.35f64 },
    );
    set_optional(
        init,
        "demuxer-hysteresis-secs",
        if remote { 0.25f64 } else { 0.1f64 },
    );
    if crate::media_policy::streamed() {
        set_optional(init, "demuxer-max-bytes", 8i64 * 1024 * 1024);
        set_optional(
            init,
            "demuxer-max-back-bytes",
            if remote { 1024i64 * 1024 } else { 0i64 },
        );
        set_optional(init, "demuxer-readahead-secs", 0.5f64);
    }
    set_optional(init, "vd-lavc-threads", 1i64);
    set_optional(init, "vd-lavc-fast", true);
    // mpv otherwise aspect-fits into the offscreen target and permanently
    // bakes letterboxing into the shared RGBA frame. Kaleidux wallpapers use
    // centered cover-fill semantics, matching the FFmpeg/appsink paths.
    set_optional(init, "panscan", 1.0f64);
    if let Some((width, height)) = render_size {
        let anchor = crate::renderer::vertical_cover_anchor(width as f32 / height.max(1) as f32);
        set_optional(init, "video-align-y", f64::from(anchor * 2.0 - 1.0));
    }

    if mpv_quality_mode().eq_ignore_ascii_case("default") {
        return;
    }

    set_optional(init, "vd-lavc-dr", "yes");
    set_optional(init, "interpolation", false);
    set_optional(init, "scale", "bilinear");
    set_optional(init, "cscale", "bilinear");
    set_optional(init, "dscale", "bilinear");
    set_optional(init, "correct-downscaling", false);
    set_optional(init, "linear-downscaling", false);
    set_optional(init, "linear-upscaling", false);
    set_optional(init, "sigmoid-upscaling", false);
    set_optional(init, "deband", false);
    set_optional(init, "dither", "no");
    set_optional(init, "dither-depth", "no");
    set_optional(init, "temporal-dither", false);
    set_optional(init, "gpu-dumb-mode", "yes");
}

fn mpv_quality_mode() -> String {
    std::env::var("KLD_MPV_QUALITY")
        .ok()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or_else(|| "fast".to_string())
}

fn set_optional<T>(init: &MpvInitializer, name: &str, value: T)
where
    T: libmpv2::SetData,
{
    if let Err(error) = init.set_option(name, value) {
        warn!("[VIDEO] libmpv ignored {name} option: {error}");
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn native_gl_overlay_requires_explicit_request_and_target() {
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::NativeGlOverlayDiagnostic, true, true),
            MpvRenderApi::NativeGlOverlayDiagnostic
        );
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::NativeGlOverlayDiagnostic, false, true),
            MpvRenderApi::ComposedGl
        );
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::ComposedSoftware, true, true),
            MpvRenderApi::Software
        );
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::NativeGlOverlayDiagnostic, false, false),
            MpvRenderApi::Software
        );
    }

    #[test]
    fn composed_gl_requires_a_created_target() {
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::ComposedGl, false, true),
            MpvRenderApi::ComposedGl
        );
        assert_eq!(
            render_api_for_request(MpvRenderApiRequest::ComposedGl, false, false),
            MpvRenderApi::Software
        );
    }

    #[test]
    fn non_nvidia_adapters_skip_cuda_hwdec_probes() {
        assert_eq!(default_hwdec_mode(Some(PCI_VENDOR_INTEL)), "vaapi");
        assert_eq!(default_hwdec_mode(Some(PCI_VENDOR_AMD)), "vaapi");
    }

    #[test]
    fn nvidia_and_unknown_adapters_keep_safe_auto_detection() {
        assert_eq!(default_hwdec_mode(Some(0x10de)), "auto-safe");
        assert_eq!(default_hwdec_mode(None), "auto-safe");
    }
}
