use gst::prelude::*;
use gstreamer as gst;
use gstreamer_allocators as gst_alloc;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use tracing::info;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoMode {
    Auto,
    StrictCuda,
    ForceCpu,
    ForceDmaBuf,
    ForceNv12,
    ForceRgba,
}

static VIDEO_MODE: AtomicU8 = AtomicU8::new(0);
static VIDEO_BACKEND_REQUEST: AtomicU8 = AtomicU8::new(0);
static RENDERER_VENDOR: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);

pub(crate) fn set_renderer_vendor(vendor: u32) {
    RENDERER_VENDOR.store(vendor, Ordering::Release);
}

#[cfg(feature = "backend-ffmpeg")]
pub(super) fn renderer_vendor() -> u32 {
    RENDERER_VENDOR.load(Ordering::Acquire)
}
// 0 = renderer has not selected an adapter yet, 1 = supported, 2 = unsupported.
// Capability logging happens before WGPU initialization, so unknown remains
// optimistic; sink caps are built only after the renderer has resolved it.
static P010_SAMPLING_SUPPORT: AtomicU8 = AtomicU8::new(0);
static VIDEO_CAPABILITIES: once_cell::sync::Lazy<parking_lot::Mutex<Option<VideoCapabilities>>> =
    once_cell::sync::Lazy::new(|| parking_lot::Mutex::new(None));
pub(super) static CPU_VIDEO_FALLBACK_WARNED: AtomicBool = AtomicBool::new(false);

pub fn set_p010_sampling_supported(supported: bool) {
    P010_SAMPLING_SUPPORT.store(if supported { 1 } else { 2 }, Ordering::Release);
}

pub fn p010_sampling_supported() -> Option<bool> {
    match P010_SAMPLING_SUPPORT.load(Ordering::Acquire) {
        1 => Some(true),
        2 => Some(false),
        _ => None,
    }
}

fn p010_may_be_negotiated() -> bool {
    p010_sampling_supported() != Some(false)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoBackendKind {
    Appsink,
    Mpv,
    Ffmpeg,
    Gif,
    Web,
    Workshop,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum VideoBackendRequest {
    Auto,
    ForceAppsink,
    ForceMpv,
    ForceFfmpeg,
}

const NVCODEC_DECODER_FACTORIES: [&str; 5] =
    ["nvh264dec", "nvh265dec", "nvav1dec", "nvvp9dec", "nvvp8dec"];
/// Modern `va` plugin (gst-plugins-bad >= 1.22).
const VAAPI_DECODER_FACTORIES: [&str; 5] =
    ["vah264dec", "vah265dec", "vaav1dec", "vavp9dec", "vavp8dec"];
/// Legacy `gstreamer-vaapi` plugin element names, still shipped by several
/// distributions alongside or instead of the modern `va` plugin.
const LEGACY_VAAPI_DECODER_FACTORIES: [&str; 6] = [
    "vaapih264dec",
    "vaapih265dec",
    "vaapivp9dec",
    "vaapivp8dec",
    "vaapimpeg2dec",
    "vaapijpegdec",
];
const CUDA_SUPPORT_FACTORIES: [&str; 4] = [
    "cudaconvert",
    "cudaconvertscale",
    "cudadownload",
    "cudaupload",
];

#[derive(Debug, Clone, Default)]
pub struct VideoCapabilities {
    pub has_nvidia_driver: bool,
    pub nvcodec_decoders: Vec<&'static str>,
    pub vaapi_decoders: Vec<&'static str>,
    pub cuda_elements: Vec<&'static str>,
}

impl VideoCapabilities {
    pub fn has_cuda_path(&self) -> bool {
        self.has_nvidia_driver
            && !self.nvcodec_decoders.is_empty()
            && !self.cuda_elements.is_empty()
    }
}

impl VideoMode {
    pub fn cli_label(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::StrictCuda => "cuda",
            Self::ForceCpu => "cpu",
            Self::ForceDmaBuf => "dmabuf",
            Self::ForceNv12 => "nv12",
            Self::ForceRgba => "rgba",
        }
    }
}

pub fn set_video_backend_request(request: VideoBackendRequest) {
    let value = match request {
        VideoBackendRequest::Auto => 0,
        VideoBackendRequest::ForceAppsink => 1,
        VideoBackendRequest::ForceMpv => 2,
        VideoBackendRequest::ForceFfmpeg => 3,
    };
    VIDEO_BACKEND_REQUEST.store(value, Ordering::Relaxed);
}

pub fn get_video_backend_request() -> VideoBackendRequest {
    match VIDEO_BACKEND_REQUEST.load(Ordering::Relaxed) {
        1 => VideoBackendRequest::ForceAppsink,
        2 => VideoBackendRequest::ForceMpv,
        3 => VideoBackendRequest::ForceFfmpeg,
        _ => VideoBackendRequest::Auto,
    }
}

pub fn resolve_video_backend_request(request: VideoBackendRequest) -> VideoBackendRequest {
    match request {
        VideoBackendRequest::Auto => match get_video_backend_request() {
            VideoBackendRequest::Auto
                if get_video_mode() != VideoMode::Auto
                    && !(get_video_mode() == VideoMode::ForceCpu
                        && cfg!(feature = "backend-ffmpeg")) =>
            {
                VideoBackendRequest::ForceAppsink
            }
            VideoBackendRequest::Auto => default_video_backend_request(),
            selected => selected,
        },
        forced => forced,
    }
}

pub fn default_video_backend_request() -> VideoBackendRequest {
    if cfg!(feature = "backend-ffmpeg") {
        VideoBackendRequest::ForceFfmpeg
    } else if cfg!(feature = "backend-mpv") {
        VideoBackendRequest::ForceMpv
    } else if cfg!(feature = "backend-appsink") {
        VideoBackendRequest::ForceAppsink
    } else {
        VideoBackendRequest::Auto
    }
}

pub fn validate_video_mode_backend(
    mode: VideoMode,
    backend: VideoBackendRequest,
) -> anyhow::Result<()> {
    anyhow::ensure!(
        mode == VideoMode::Auto
            || (mode == VideoMode::ForceCpu
                && backend == VideoBackendRequest::ForceFfmpeg
                && video_backend_is_enabled(backend))
            || (backend == VideoBackendRequest::ForceAppsink && video_backend_is_enabled(backend)),
        "--video-mode {} requires --video-backend appsink (Cargo feature backend-appsink); FFmpeg supports auto/cpu and mpv supports auto",
        mode.cli_label()
    );
    Ok(())
}

pub fn video_backend_is_enabled(request: VideoBackendRequest) -> bool {
    match request {
        VideoBackendRequest::Auto => default_video_backend_request() != VideoBackendRequest::Auto,
        VideoBackendRequest::ForceAppsink => cfg!(feature = "backend-appsink"),
        VideoBackendRequest::ForceMpv => cfg!(feature = "backend-mpv"),
        VideoBackendRequest::ForceFfmpeg => cfg!(feature = "backend-ffmpeg"),
    }
}

pub fn video_backend_feature(request: VideoBackendRequest) -> &'static str {
    match request {
        VideoBackendRequest::Auto => "one of backend-ffmpeg, backend-mpv, or backend-appsink",
        VideoBackendRequest::ForceAppsink => "backend-appsink",
        VideoBackendRequest::ForceMpv => "backend-mpv",
        VideoBackendRequest::ForceFfmpeg => "backend-ffmpeg",
    }
}

pub fn enabled_video_backend_labels() -> Vec<&'static str> {
    let mut enabled = Vec::with_capacity(3);
    if cfg!(feature = "backend-ffmpeg") {
        enabled.push("ffmpeg");
    }
    if cfg!(feature = "backend-mpv") {
        enabled.push("mpv");
    }
    if cfg!(feature = "backend-appsink") {
        enabled.push("appsink");
    }
    enabled
}

pub fn mpv_backend_is_explicitly_forced() -> bool {
    matches!(get_video_backend_request(), VideoBackendRequest::ForceMpv)
}

pub fn set_video_mode(mode: VideoMode) {
    let val = match mode {
        VideoMode::Auto => 0,
        VideoMode::StrictCuda => 1,
        VideoMode::ForceCpu => 2,
        VideoMode::ForceDmaBuf => 3,
        VideoMode::ForceNv12 => 4,
        VideoMode::ForceRgba => 5,
    };
    VIDEO_MODE.store(val, Ordering::SeqCst);
    info!("[VIDEO] Video mode set to {:?}", mode);
}

pub fn get_video_mode() -> VideoMode {
    match VIDEO_MODE.load(Ordering::SeqCst) {
        1 => VideoMode::StrictCuda,
        2 => VideoMode::ForceCpu,
        3 => VideoMode::ForceDmaBuf,
        4 => VideoMode::ForceNv12,
        5 => VideoMode::ForceRgba,
        _ => VideoMode::Auto,
    }
}
fn rgba_caps() -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .field("format", "RGBA")
        .build()
}

fn i420_caps() -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .field("format", "I420")
        .build()
}

fn nv12_caps() -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .field("format", "NV12")
        .build()
}

fn p010_caps() -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .field("format", "P010_10LE")
        .build()
}

fn dmabuf_nv12_caps() -> gst::Caps {
    if !super::import_caps::nv12_formats()
        .iter()
        .any(|format| format == "NV12")
    {
        return gst::Caps::new_empty();
    }
    gst::Caps::builder("video/x-raw")
        .features([gst_alloc::CAPS_FEATURE_MEMORY_DMABUF.as_str()])
        .field("format", "NV12")
        .build()
}

fn dmabuf_dma_drm_caps() -> gst::Caps {
    // Advertise only NV12 modifiers supported by the selected rendering device.
    if !super::import_caps::can_import_dmabuf() {
        return gst::Caps::new_empty();
    }
    gst::Caps::builder("video/x-raw")
        .features([gst_alloc::CAPS_FEATURE_MEMORY_DMABUF.as_str()])
        .field("format", "DMA_DRM")
        .field(
            "drm-format",
            gst::List::new(super::import_caps::nv12_formats()),
        )
        .build()
}

fn cuda_nv12_caps() -> gst::Caps {
    gst::Caps::builder("video/x-raw")
        .features(["memory:CUDAMemory"])
        .field("format", "NV12")
        .build()
}

pub(crate) fn chroma_plane_extent(width: u32, height: u32) -> (u32, u32) {
    (width.div_ceil(2), height.div_ceil(2))
}

fn element_factories_available(names: &[&'static str]) -> Vec<&'static str> {
    names
        .iter()
        .copied()
        .filter(|name| gst::ElementFactory::find(name).is_some())
        .collect()
}

pub fn detect_video_capabilities() -> VideoCapabilities {
    let mut vaapi_decoders = element_factories_available(&VAAPI_DECODER_FACTORIES);
    vaapi_decoders.extend(element_factories_available(&LEGACY_VAAPI_DECODER_FACTORIES));
    VideoCapabilities {
        has_nvidia_driver: std::fs::metadata("/proc/driver/nvidia/gpus").is_ok(),
        nvcodec_decoders: element_factories_available(&NVCODEC_DECODER_FACTORIES),
        vaapi_decoders,
        cuda_elements: element_factories_available(&CUDA_SUPPORT_FACTORIES),
    }
}

pub fn refresh_video_capabilities() -> VideoCapabilities {
    let capabilities = detect_video_capabilities();
    *VIDEO_CAPABILITIES.lock() = Some(capabilities.clone());
    capabilities
}

pub fn current_video_capabilities() -> VideoCapabilities {
    if let Some(capabilities) = VIDEO_CAPABILITIES.lock().clone() {
        capabilities
    } else {
        refresh_video_capabilities()
    }
}

fn caps_ladder_for_mode(mode: VideoMode, capabilities: &VideoCapabilities) -> Vec<gst::Caps> {
    match mode {
        VideoMode::ForceRgba => vec![rgba_caps()],
        VideoMode::ForceCpu => {
            let mut ladder = Vec::new();
            if p010_may_be_negotiated() {
                ladder.push(p010_caps());
            }
            ladder.extend([nv12_caps(), i420_caps(), rgba_caps()]);
            ladder
        }
        VideoMode::ForceNv12 => vec![nv12_caps()],
        VideoMode::ForceDmaBuf => vec![dmabuf_dma_drm_caps(), dmabuf_nv12_caps()],
        VideoMode::StrictCuda => vec![cuda_nv12_caps()],
        VideoMode::Auto => {
            let mut ladder = Vec::new();
            if capabilities.has_cuda_path() {
                ladder.push(cuda_nv12_caps());
            }
            ladder.push(dmabuf_dma_drm_caps());
            ladder.push(dmabuf_nv12_caps());
            if p010_may_be_negotiated() {
                ladder.push(p010_caps());
            }
            ladder.push(nv12_caps());
            ladder.push(i420_caps());
            ladder.push(rgba_caps());
            ladder
        }
    }
}

fn dmabuf_caps_labels() -> Vec<&'static str> {
    let mut labels = Vec::new();
    if super::import_caps::can_import_dmabuf() {
        labels.push("DMA_DRM NV12");
    }
    if super::import_caps::nv12_formats()
        .iter()
        .any(|format| format == "NV12")
    {
        labels.push("linear DMABuf NV12");
    }
    labels
}

pub fn caps_ladder_labels(mode: VideoMode, capabilities: &VideoCapabilities) -> Vec<&'static str> {
    match mode {
        VideoMode::ForceRgba => vec!["RGBA"],
        VideoMode::ForceCpu => {
            let mut labels = Vec::new();
            if p010_may_be_negotiated() {
                labels.push("P010");
            }
            labels.extend(["NV12", "I420", "RGBA"]);
            labels
        }
        VideoMode::ForceNv12 => vec!["NV12"],
        VideoMode::ForceDmaBuf => dmabuf_caps_labels(),
        VideoMode::StrictCuda => vec!["CUDAMemory NV12"],
        VideoMode::Auto => {
            let mut labels = Vec::new();
            if capabilities.has_cuda_path() {
                labels.push("CUDAMemory NV12");
            }
            labels.extend(dmabuf_caps_labels());
            if p010_may_be_negotiated() {
                labels.push("P010");
            }
            labels.push("NV12");
            labels.push("I420");
            labels.push("RGBA");
            labels
        }
    }
}

pub(super) fn build_video_sink_caps(
    mode: VideoMode,
    capabilities: &VideoCapabilities,
) -> gst::Caps {
    let mut ladder = caps_ladder_for_mode(mode, capabilities).into_iter();
    let mut caps = ladder.next().unwrap_or_else(rgba_caps);
    for next_caps in ladder {
        caps.merge(next_caps);
    }
    caps
}

pub fn validate_selected_video_mode(mode: VideoMode) -> anyhow::Result<VideoCapabilities> {
    let capabilities = refresh_video_capabilities();
    let caps_ladder = caps_ladder_labels(mode, &capabilities);

    info!(
        "[VIDEO] Negotiation requested_mode={} nvidia_driver={} nvcodec={:?} cuda_elements={:?} caps_ladder={:?}",
        mode.cli_label(),
        capabilities.has_nvidia_driver,
        capabilities.nvcodec_decoders,
        capabilities.cuda_elements,
        caps_ladder
    );

    if matches!(mode, VideoMode::StrictCuda) && !capabilities.has_cuda_path() {
        anyhow::bail!(
            "--video-mode cuda requires a working GStreamer CUDA path (nvidia_driver={} nvcodec={:?} cuda_elements={:?})",
            capabilities.has_nvidia_driver,
            capabilities.nvcodec_decoders,
            capabilities.cuda_elements
        );
    }

    Ok(capabilities)
}
pub(super) fn is_nvcodec_decoder_factory(factory_name: &str) -> bool {
    NVCODEC_DECODER_FACTORIES.contains(&factory_name)
}
/// Configure GStreamer decoder element ranks based on detected GPU vendor.
/// On NVIDIA: boost nvcodec decoders above VA-API so GStreamer picks native
/// NVDEC (which can export DMA-BUF via cudadownload) instead of the VA-API
/// shim (nvidia-vaapi-driver, which cannot export DMA-BUF).
pub fn configure_hw_decoders() {
    let capabilities = refresh_video_capabilities();
    let mode = get_video_mode();

    if matches!(mode, VideoMode::ForceCpu) {
        let mut demoted_nvcodec = Vec::new();
        for name in NVCODEC_DECODER_FACTORIES {
            if let Some(factory) = gst::ElementFactory::find(name) {
                factory.set_rank(gst::Rank::MARGINAL);
                demoted_nvcodec.push(name);
            }
        }

        let mut demoted_vaapi = Vec::new();
        for name in VAAPI_DECODER_FACTORIES
            .iter()
            .chain(LEGACY_VAAPI_DECODER_FACTORIES.iter())
        {
            if let Some(factory) = gst::ElementFactory::find(name) {
                factory.set_rank(gst::Rank::MARGINAL);
                demoted_vaapi.push(*name);
            }
        }

        info!(
            "[VIDEO] CPU mode requested: demoted hardware decoders nvcodec {:?}, vaapi {:?}; software decode/system-memory formats will be preferred when available",
            demoted_nvcodec, demoted_vaapi
        );
        return;
    }

    if capabilities.has_nvidia_driver {
        let mut boosted = Vec::new();
        for name in NVCODEC_DECODER_FACTORIES {
            if let Some(factory) = gst::ElementFactory::find(name) {
                factory.set_rank(gst::Rank::PRIMARY + 1);
                boosted.push(name);
            }
        }

        let mut demoted = Vec::new();
        for name in VAAPI_DECODER_FACTORIES
            .iter()
            .chain(LEGACY_VAAPI_DECODER_FACTORIES.iter())
        {
            if let Some(factory) = gst::ElementFactory::find(name) {
                factory.set_rank(gst::Rank::MARGINAL);
                demoted.push(*name);
            }
        }

        info!(
            "[VIDEO] NVIDIA detected: boosted nvcodec {:?}, demoted VA-API {:?}, cuda_elements {:?}, cuda_path={}",
            boosted,
            demoted,
            capabilities.cuda_elements,
            capabilities.has_cuda_path()
        );
    } else if capabilities.vaapi_decoders.is_empty() {
        tracing::warn!(
            "[VIDEO] Non-NVIDIA GPU but no VA-API decoder elements found (checked modern va* and legacy vaapi* factories); install gst-plugins-bad and/or gstreamer-vaapi for DMA-BUF zero-copy. Appsink will negotiate CPU-memory NV12/I420 decode"
        );
    } else {
        info!(
            "[VIDEO] Non-NVIDIA GPU: VA-API decoders preferred for DMA-BUF zero-copy (vaapi={:?})",
            capabilities.vaapi_decoders
        );
    }
}

#[cfg(test)]
mod tests {
    use super::{
        VideoBackendRequest, VideoCapabilities, VideoMode, build_video_sink_caps,
        default_video_backend_request, validate_video_mode_backend,
    };
    use gstreamer as gst;
    use gstreamer_allocators as gst_alloc;

    #[test]
    fn default_backend_respects_the_compiled_feature_set() {
        let expected = if cfg!(feature = "backend-ffmpeg") {
            VideoBackendRequest::ForceFfmpeg
        } else if cfg!(feature = "backend-mpv") {
            VideoBackendRequest::ForceMpv
        } else if cfg!(feature = "backend-appsink") {
            VideoBackendRequest::ForceAppsink
        } else {
            VideoBackendRequest::Auto
        };
        assert_eq!(default_video_backend_request(), expected);
    }

    #[test]
    fn explicit_decode_modes_are_not_silently_ignored() {
        for mode in [
            VideoMode::ForceCpu,
            VideoMode::StrictCuda,
            VideoMode::ForceDmaBuf,
            VideoMode::ForceNv12,
            VideoMode::ForceRgba,
        ] {
            assert_eq!(
                validate_video_mode_backend(mode, VideoBackendRequest::ForceFfmpeg).is_ok(),
                mode == VideoMode::ForceCpu && cfg!(feature = "backend-ffmpeg")
            );
            assert!(validate_video_mode_backend(mode, VideoBackendRequest::ForceMpv).is_err());
            assert_eq!(
                validate_video_mode_backend(mode, VideoBackendRequest::ForceAppsink).is_ok(),
                cfg!(feature = "backend-appsink")
            );
        }
        assert!(
            validate_video_mode_backend(VideoMode::Auto, VideoBackendRequest::ForceFfmpeg).is_ok()
        );
    }

    #[test]
    fn dmabuf_caps_offer_dma_drm_before_linear_compatibility() {
        gst::init().expect("GStreamer should initialize");
        let caps = build_video_sink_caps(VideoMode::ForceDmaBuf, &VideoCapabilities::default());
        assert_eq!(caps.size(), 2);
        assert_eq!(
            caps.structure(0)
                .expect("modern structure")
                .get::<&str>("format")
                .expect("modern format"),
            "DMA_DRM"
        );
        assert_eq!(
            caps.structure(1)
                .expect("linear structure")
                .get::<&str>("format")
                .expect("linear format"),
            "NV12"
        );
        assert!(caps.features(0).is_some_and(|features| {
            features.contains(gst_alloc::CAPS_FEATURE_MEMORY_DMABUF.as_str())
        }));
    }
}
