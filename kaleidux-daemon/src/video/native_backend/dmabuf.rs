use super::capabilities::NativeDecoderApi;
use super::drm_mapping::map_drm_prime_layout;
use crate::video::{
    NativeDmaBufFrame, NativeDmaBufPlane, VideoFrame, VideoFrameFormat, VideoFrameStorage,
};
use ffmpeg_next::ffi;
use ffmpeg_next::util::frame::video::Video;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use tracing::warn;

const MAX_CACHED_SURFACE_LAYOUTS: usize = 64;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct SurfaceLayoutKey {
    api: NativeDecoderApi,
    frames_context: usize,
    surface_id: u64,
    width: u32,
    height: u32,
}

const fn fourcc(a: u8, b: u8, c: u8, d: u8) -> u32 {
    (a as u32) | ((b as u32) << 8) | ((c as u32) << 16) | ((d as u32) << 24)
}

pub(super) use crate::video::vaapi_layout::SurfaceLayout as CachedSurfaceLayout;

pub struct NativeSurfaceExporter {
    layouts: HashMap<SurfaceLayoutKey, CachedSurfaceLayout>,
    layout_order: VecDeque<SurfaceLayoutKey>,
    frame_pool: Arc<parking_lot::Mutex<Vec<Video>>>,
}

const MAX_REUSABLE_FRAMES: usize = 16;

struct MappedNativeFrame {
    _mapped: Video,
    _decoded: Arc<dyn std::any::Any + Send + Sync>,
}

pub(super) struct RecycledNativeFrame {
    frame: Option<Video>,
    pool: Arc<parking_lot::Mutex<Vec<Video>>>,
}

impl Drop for RecycledNativeFrame {
    fn drop(&mut self) {
        let Some(mut frame) = self.frame.take() else {
            return;
        };
        // SAFETY: this lease is the last owner of the AVFrame wrapper. Drop
        // all buffer references before returning the wrapper to the worker's
        // bounded reuse pool.
        unsafe { ffi::av_frame_unref(frame.as_mut_ptr()) };
        let mut pool = self.pool.lock();
        if pool.len() < MAX_REUSABLE_FRAMES {
            pool.push(frame);
        }
    }
}

impl NativeSurfaceExporter {
    pub(super) fn retain_frame(&self, frame: Video) -> Arc<dyn std::any::Any + Send + Sync> {
        Arc::new(RecycledNativeFrame {
            frame: Some(frame),
            pool: self.frame_pool.clone(),
        })
    }
    pub fn new() -> Self {
        Self {
            layouts: HashMap::new(),
            layout_order: VecDeque::new(),
            frame_pool: Arc::new(parking_lot::Mutex::new(Vec::new())),
        }
    }

    pub fn acquire_decode_frame(&self) -> Video {
        self.frame_pool.lock().pop().unwrap_or_else(Video::empty)
    }

    pub fn recycle_decode_frame(&self, mut frame: Video) {
        // SAFETY: the decode worker owns this frame exclusively and no storage
        // lease references it.
        unsafe { ffi::av_frame_unref(frame.as_mut_ptr()) };
        let mut pool = self.frame_pool.lock();
        if pool.len() < MAX_REUSABLE_FRAMES {
            pool.push(frame);
        }
    }

    pub fn export_hardware_yuv(
        &mut self,
        decoded: Video,
        api: NativeDecoderApi,
        session_id: u64,
        pts_ns: Option<u64>,
        duration_ns: Option<u64>,
    ) -> Result<VideoFrame, (anyhow::Error, Video)> {
        let p010 = super::native_storage_format(&decoded) == ffmpeg_next::format::Pixel::P010LE;
        let width = decoded.width();
        let height = decoded.height();
        let color = super::native_color_metadata(&decoded);
        let geometry = super::native_geometry(&decoded);
        if api == NativeDecoderApi::Vaapi
            && let Err(error) = sync_vaapi_surface(&decoded)
        {
            return Err((error, decoded));
        }
        // VAAPI stores VASurfaceID in data[3]. Vulkan frames store an AVVkFrame
        // owner in data[0]; object inode/modifier data remains part of the renderer
        // cache key, so this API-local identifier cannot alias decoder generations.
        // SAFETY: `decoded` is a live hardware AVFrame selected by libavcodec.
        let surface_id = unsafe {
            match api {
                NativeDecoderApi::Vaapi => (*decoded.as_ptr()).data[3] as usize as u64,
                _ => (*decoded.as_ptr()).data[0] as usize as u64,
            }
        };
        let layout_key = SurfaceLayoutKey {
            api,
            frames_context: hardware_frames_context_identity(&decoded),
            surface_id,
            width,
            height,
        };
        // Vulkan mapping performs timeline waits and transfers ownership for
        // each decode. Reusing only its fd layout would skip that handoff.
        let mut mapped_lease = None;
        let layout = if api == NativeDecoderApi::VulkanVideo {
            match map_drm_prime_layout(&decoded, api) {
                Ok((layout, mapped)) => {
                    mapped_lease = Some(mapped);
                    layout
                }
                Err(error) => return Err((error, decoded)),
            }
        } else if let Some(layout) = self.layouts.get(&layout_key) {
            if let Some(position) = self.layout_order.iter().position(|key| key == &layout_key) {
                self.layout_order.remove(position);
            }
            self.layout_order.push_back(layout_key);
            layout.clone()
        } else {
            let layout = match map_surface_layout(&decoded, api, p010) {
                Ok(layout) => layout,
                Err(error) => return Err((error, decoded)),
            };
            if self.layouts.len() >= MAX_CACHED_SURFACE_LAYOUTS {
                if let Some(oldest_key) = self.layout_order.pop_front() {
                    self.layouts.remove(&oldest_key);
                }
            }
            self.layouts.insert(layout_key, layout.clone());
            self.layout_order.push_back(layout_key);
            layout
        };

        // The transfer path requires separate R16/GR1616 planes. Sampling
        // can instead use the 10-bit views of a single multi-plane image.
        let combined_sampling = p010
            && layout.planes[0].layer_index == layout.planes[1].layer_index
            && layout.planes[0].drm_fourcc == u32::from_le_bytes(*b"P010")
            && std::env::var_os("KLD_VULKAN_SAMPLE_DMABUF").is_some_and(|v| v == "1");
        if p010 && !combined_sampling && !p010_separate_planes(&layout.planes) {
            return Err((
                anyhow::anyhow!("P010 export lacks separate R16/GR1616 planes"),
                decoded,
            ));
        }
        let acquire_fence = if api == NativeDecoderApi::VulkanVideo {
            match crate::video::dmabuf::export_implicit_read_fence(&layout.objects) {
                Ok(fence) => Some(Arc::new(fence)),
                Err(error) => return Err((error, decoded)),
            }
        } else {
            None
        };
        let retained = self.retain_frame(decoded);
        let owner = if let Some(mapped) = mapped_lease {
            Arc::new(MappedNativeFrame {
                _mapped: mapped,
                _decoded: retained,
            }) as Arc<dyn std::any::Any + Send + Sync>
        } else {
            retained
        };
        let descriptor = NativeDmaBufFrame {
            surface_id,
            objects: layout.objects,
            planes: layout.planes,
            allocation_extent: None,
            acquire_fence,
            drm_syncobj: None,
        };
        Ok(VideoFrame {
            // Drop the map only after the renderer's copy fence releases storage.
            storage: VideoFrameStorage::Native(owner),
            width,
            height,
            stride: layout.stride,
            format: if p010 {
                VideoFrameFormat::NativeDmaBufP010 { frame: descriptor }
            } else {
                VideoFrameFormat::NativeDmaBufNv12 { frame: descriptor }
            },
            session_id,
            pts_ns,
            duration_ns,
            color,
            geometry,
        })
    }
}

fn hardware_frames_context_identity(decoded: &Video) -> usize {
    // SAFETY: decoded is a live hardware AVFrame. AVBufferRef::data points to
    // the stable AVHWFramesContext allocation for this decoder generation.
    unsafe {
        let frames_ref = (*decoded.as_ptr()).hw_frames_ctx;
        if frames_ref.is_null() {
            return 0;
        }
        (*frames_ref).data as usize
    }
}

fn p010_separate_planes(planes: &[NativeDmaBufPlane; 2]) -> bool {
    const R16: u32 = fourcc(b'R', b'1', b'6', b' ');
    const GR1616: u32 = fourcc(b'G', b'R', b'3', b'2');
    planes[0].drm_fourcc == R16
        && planes[1].drm_fourcc == GR1616
        && planes[0].layer_index != planes[1].layer_index
}

fn map_surface_layout(
    decoded: &Video,
    api: NativeDecoderApi,
    p010: bool,
) -> anyhow::Result<CachedSurfaceLayout> {
    if api == NativeDecoderApi::Vaapi
        && (!p010 || crate::video::vaapi_layout::prefer_combined_p010())
    {
        match export_vaapi_composed_layout(decoded, p010) {
            Ok(layout) => return Ok(layout),
            Err(error) => warn!(
                "[NATIVE-PATH] VAAPI composed export unavailable ({error:#}); using separate planes"
            ),
        }
    }
    map_drm_prime_layout(decoded, api).map(|(layout, _mapped)| layout)
}

#[repr(C)]
struct VaapiDeviceContext {
    display: libva_sys::VADisplay,
    _driver_quirks: u32,
}

fn export_vaapi_composed_layout(
    decoded: &Video,
    p010: bool,
) -> anyhow::Result<CachedSurfaceLayout> {
    use crate::video::vaapi_layout::ExportFormat;
    let (display, surface_id) = vaapi_display_and_surface(decoded)?;
    // SAFETY: the decoded frame remains alive and synchronized for export.
    unsafe {
        crate::video::vaapi_layout::export_surface_layout(
            libva_sys::vaExportSurfaceHandle,
            display,
            surface_id,
            if p010 {
                ExportFormat::P010Composed
            } else {
                ExportFormat::Nv12Composed
            },
            None,
        )
    }
}

fn sync_vaapi_surface(decoded: &Video) -> anyhow::Result<()> {
    let (display, surface_id) = vaapi_display_and_surface(decoded)?;
    // SAFETY: the display and surface belong to the live FFmpeg AVFrame.
    // libva requires this synchronization before an exported surface is read
    // by an external API or Wayland compositor.
    let status = unsafe { libva_sys::vaSyncSurface(display, surface_id) };
    anyhow::ensure!(
        status == libva_sys::VA_STATUS_SUCCESS as i32,
        "vaSyncSurface returned status {status}"
    );
    Ok(())
}

fn vaapi_display_and_surface(decoded: &Video) -> anyhow::Result<(libva_sys::VADisplay, u32)> {
    // SAFETY: libavcodec returned a live VAAPI AVFrame. Its hw_frames_ctx owns
    // the AVHWFramesContext/device context for at least the duration of this call.
    let (display, surface_id) = unsafe {
        let frame = &*decoded.as_ptr();
        let frames_ref = frame.hw_frames_ctx;
        anyhow::ensure!(!frames_ref.is_null(), "VAAPI frame has no hw_frames_ctx");
        let frames = (*frames_ref).data.cast::<ffi::AVHWFramesContext>();
        anyhow::ensure!(!frames.is_null(), "VAAPI hw_frames_ctx has no data");
        let device = (*frames).device_ctx;
        anyhow::ensure!(!device.is_null(), "VAAPI frames have no device context");
        anyhow::ensure!(
            (*device).type_ == ffi::AVHWDeviceType::AV_HWDEVICE_TYPE_VAAPI,
            "hardware device is not VAAPI"
        );
        let vaapi = (*device).hwctx.cast::<VaapiDeviceContext>();
        anyhow::ensure!(!vaapi.is_null(), "VAAPI device has no private context");
        ((*vaapi).display, frame.data[3] as usize as u32)
    };
    anyhow::ensure!(!display.is_null(), "VAAPI device has no display");
    Ok((display, surface_id))
}
