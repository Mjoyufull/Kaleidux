//! Opportunistically exports GStreamer-owned P010 VA surfaces without mapping them to host memory.

use super::vaapi_layout::{ExportFormat, ExportSurface, SurfaceLayout, export_surface_layout};
use super::{NativeDmaBufFrame, VideoMode};
use gstreamer as gst;
use std::ffi::c_void;
use std::hash::{Hash, Hasher};
use std::mem::MaybeUninit;
use std::os::fd::AsRawFd;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};

struct VaApi {
    _gstreamer: libloading::Library,
    _va: libloading::Library,
    buffer_display: unsafe extern "C" fn(*mut gst::ffi::GstBuffer) -> *mut c_void,
    buffer_surface: unsafe extern "C" fn(*mut gst::ffi::GstBuffer) -> u32,
    display_handle: unsafe extern "C" fn(*mut c_void) -> *mut c_void,
    sync_surface: unsafe extern "C" fn(*mut c_void, u32) -> i32,
    export_surface: ExportSurface,
}

impl VaApi {
    fn load() -> Option<Self> {
        // SAFETY: these are the public GStreamer VA and libva ABIs. Both
        // libraries are retained until process shutdown with their symbols.
        unsafe {
            let gstreamer = libloading::Library::new("libgstva-1.0.so.0").ok()?;
            let va = libloading::Library::new("libva.so.2").ok()?;
            Some(Self {
                buffer_display: *gstreamer.get(b"gst_va_buffer_peek_display\0").ok()?,
                buffer_surface: *gstreamer.get(b"gst_va_buffer_get_surface\0").ok()?,
                display_handle: *gstreamer.get(b"gst_va_display_get_va_dpy\0").ok()?,
                sync_surface: *va.get(b"vaSyncSurface\0").ok()?,
                export_surface: *va.get(b"vaExportSurfaceHandle\0").ok()?,
                _gstreamer: gstreamer,
                _va: va,
            })
        }
    }
}

static IMPORT_FAILED: AtomicBool = AtomicBool::new(false);

pub(crate) fn report_import_failure() -> bool {
    !IMPORT_FAILED.swap(true, Ordering::AcqRel)
}

#[derive(Default)]
pub(super) struct VaapiSurfaceExporter {
    export_failed: bool,
}

impl VaapiSurfaceExporter {
    pub(super) fn export_p010(
        &mut self,
        buffer: &gst::BufferRef,
        extent: (u32, u32),
    ) -> Option<(NativeDmaBufFrame, u32)> {
        if self.export_failed
            || IMPORT_FAILED.load(Ordering::Acquire)
            || super::get_video_mode() != VideoMode::Auto
            || super::capabilities::p010_sampling_supported() != Some(true)
            || !super::import_caps::can_import_dmabuf()
            || buffer.n_memory() != 1
            || !buffer.peek_memory(0).is_type("VAMemory")
        {
            return None;
        }
        static API: OnceLock<Option<VaApi>> = OnceLock::new();
        let api = API.get_or_init(VaApi::load).as_ref()?;
        let pointer = buffer.as_ptr() as *mut gst::ffi::GstBuffer;
        // SAFETY: buffer owns its GstVaMemory and the associated display.
        // The public VA library returns null for non-VA buffers.
        let (display, surface) = unsafe {
            let wrapper = (api.buffer_display)(pointer);
            if wrapper.is_null() {
                return None;
            }
            ((api.display_handle)(wrapper), (api.buffer_surface)(pointer))
        };
        if display.is_null() || surface == u32::MAX {
            return None;
        }
        // Libva requires synchronization before an exported surface is read.
        // The renderer retains this GstBuffer until its Vulkan copy completes.
        if unsafe { (api.sync_surface)(display, surface) } != 0 {
            self.export_failed = true;
            tracing::warn!("[GST-VAAPI] P010 surface synchronization failed; using CPU delivery");
            return None;
        }
        // A GStreamer pool can recycle surface IDs after renegotiation.
        // Export the current buffer's real objects each time and let the
        // existing inode-keyed Vulkan cache reuse its imported GPU images.
        // SAFETY: the retained, synchronized buffer owns this producer surface.
        let export = |format| unsafe {
            export_surface_layout(api.export_surface, display, surface, format, Some(extent))
        };
        let exported = if super::vaapi_layout::prefer_combined_p010() {
            export(ExportFormat::P010Composed).or_else(|_| export(ExportFormat::P010Separate))
        } else {
            export(ExportFormat::P010Separate)
        };
        let layout = match exported {
            Ok(layout) => layout,
            Err(error) => {
                self.export_failed = true;
                tracing::warn!("[GST-VAAPI] P010 export failed ({error:#}); using CPU delivery");
                return None;
            }
        };
        let Some(surface_id) = allocation_identity(surface, &layout) else {
            self.export_failed = true;
            tracing::warn!(
                "[GST-VAAPI] could not identify the P010 allocation; using CPU delivery"
            );
            return None;
        };
        Some((
            NativeDmaBufFrame {
                surface_id,
                objects: layout.objects,
                planes: layout.planes,
                allocation_extent: layout.allocation_extent,
                acquire_fence: None,
                drm_syncobj: None,
            },
            layout.stride,
        ))
    }
}

fn allocation_identity(surface: u32, layout: &SurfaceLayout) -> Option<u64> {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    surface.hash(&mut hasher);
    for object in layout.objects.iter() {
        let mut info = MaybeUninit::<libc::stat>::uninit();
        // SAFETY: the exported object owns its fd and fstat initializes info
        // on success. Including the inode distinguishes recycled VA IDs.
        if unsafe { libc::fstat(object.fd.as_raw_fd(), info.as_mut_ptr()) } != 0 {
            return None;
        }
        let info = unsafe { info.assume_init() };
        info.st_dev.hash(&mut hasher);
        info.st_ino.hash(&mut hasher);
        object.modifier.hash(&mut hasher);
    }
    for plane in &layout.planes {
        plane.offset.hash(&mut hasher);
        plane.pitch.hash(&mut hasher);
        plane.object_index.hash(&mut hasher);
    }
    Some(hasher.finish())
}
