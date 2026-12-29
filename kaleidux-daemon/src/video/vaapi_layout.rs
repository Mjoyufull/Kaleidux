//! Owns exported VA-API PRIME descriptors shared by native and appsink decoders.

use super::{NativeDmaBufObject, NativeDmaBufPlane};
use std::ffi::c_void;
use std::os::fd::{FromRawFd, OwnedFd};
use std::sync::Arc;

const fn fourcc(a: u8, b: u8, c: u8, d: u8) -> u32 {
    (a as u32) | ((b as u32) << 8) | ((c as u32) << 16) | ((d as u32) << 24)
}
#[cfg(feature = "backend-ffmpeg")]
const DRM_FORMAT_NV12: u32 = fourcc(b'N', b'V', b'1', b'2');
const DRM_FORMAT_P010: u32 = fourcc(b'P', b'0', b'1', b'0');
const DRM_FORMAT_R16: u32 = fourcc(b'R', b'1', b'6', b' ');
const DRM_FORMAT_GR1616: u32 = fourcc(b'G', b'R', b'3', b'2');

// va.h / va_drmcommon.h. Kept at this ABI boundary so appsink-only builds
// can discover libva dynamically without adding a development dependency.
const VA_DRM_PRIME_2: u32 = 0x4000_0000;
const VA_EXPORT_READ_ONLY: u32 = 0x0001;
const VA_EXPORT_SEPARATE_LAYERS: u32 = 0x0004;
const VA_EXPORT_COMPOSED_LAYERS: u32 = 0x0008;

pub(super) type ExportSurface =
    unsafe extern "C" fn(*mut c_void, u32, u32, u32, *mut c_void) -> i32;

#[derive(Clone)]
pub(super) struct SurfaceLayout {
    pub(super) objects: Arc<[NativeDmaBufObject]>,
    pub(super) planes: [NativeDmaBufPlane; 2],
    pub(super) stride: u32,
    pub(super) allocation_extent: Option<(u32, u32)>,
}

#[derive(Clone, Copy)]
pub(super) enum ExportFormat {
    #[cfg(feature = "backend-ffmpeg")]
    Nv12Composed,
    P010Composed,
    P010Separate,
}

pub(super) fn prefer_combined_p010() -> bool {
    std::env::var_os("KLD_VULKAN_SAMPLE_DMABUF").is_some_and(|v| v == "1")
        && std::env::var_os("KLD_VULKAN_COMBINED_P010").is_some_and(|v| v == "1")
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct VaDrmPrimeObject {
    fd: i32,
    size: u32,
    modifier: u64,
}

#[repr(C)]
#[derive(Clone, Copy, Default)]
struct VaDrmPrimeLayer {
    drm_format: u32,
    num_planes: u32,
    object_index: [u32; 4],
    offset: [u32; 4],
    pitch: [u32; 4],
}

#[repr(C)]
struct VaDrmPrimeDescriptor {
    fourcc: u32,
    width: u32,
    height: u32,
    num_objects: u32,
    objects: [VaDrmPrimeObject; 4],
    num_layers: u32,
    layers: [VaDrmPrimeLayer; 4],
}

impl Default for VaDrmPrimeDescriptor {
    fn default() -> Self {
        Self {
            fourcc: 0,
            width: 0,
            height: 0,
            num_objects: 0,
            objects: [VaDrmPrimeObject {
                fd: -1,
                size: 0,
                modifier: 0,
            }; 4],
            num_layers: 0,
            layers: [VaDrmPrimeLayer::default(); 4],
        }
    }
}

/// # Safety
/// The display and surface must belong to a live, synchronized VA frame.
/// The export function must implement the libva vaExportSurfaceHandle ABI.
pub(super) unsafe fn export_surface_layout(
    export: ExportSurface,
    display: *mut c_void,
    surface_id: u32,
    format: ExportFormat,
    expected_extent: Option<(u32, u32)>,
) -> anyhow::Result<SurfaceLayout> {
    let mut descriptor = VaDrmPrimeDescriptor::default();
    let flags = match format {
        #[cfg(feature = "backend-ffmpeg")]
        ExportFormat::Nv12Composed => VA_EXPORT_COMPOSED_LAYERS,
        ExportFormat::P010Composed => VA_EXPORT_COMPOSED_LAYERS,
        ExportFormat::P010Separate => VA_EXPORT_SEPARATE_LAYERS,
    };
    // SAFETY: callers retain the synchronized producer buffer and loaded ABI.
    let status = unsafe {
        export(
            display,
            surface_id,
            VA_DRM_PRIME_2,
            VA_EXPORT_READ_ONLY | flags,
            std::ptr::addr_of_mut!(descriptor).cast(),
        )
    };
    anyhow::ensure!(
        status == 0,
        "vaExportSurfaceHandle returned status {status}"
    );
    adopt_layout(descriptor, format, expected_extent)
}

fn adopt_layout(
    descriptor: VaDrmPrimeDescriptor,
    format: ExportFormat,
    expected_extent: Option<(u32, u32)>,
) -> anyhow::Result<SurfaceLayout> {
    // Adopt every returned fd before validating metadata so any later failure
    // closes the exported objects automatically.
    let exported_slot_count = (descriptor.num_objects as usize).min(descriptor.objects.len());
    let mut exported_fds: [Option<OwnedFd>; 4] = std::array::from_fn(|index| {
        let fd = descriptor.objects[index].fd;
        (index < exported_slot_count
            && fd >= 0
            && !descriptor.objects[..index]
                .iter()
                .any(|object| object.fd == fd))
        .then(|| {
            // SAFETY: libva transfers ownership of each reported fd.
            // Duplicate or invalid descriptors are rejected below.
            unsafe { OwnedFd::from_raw_fd(fd) }
        })
    });
    let object_count = descriptor.num_objects as usize;
    anyhow::ensure!(
        (1..=4).contains(&object_count),
        "invalid VA export object count {object_count}"
    );
    let mut objects = Vec::with_capacity(object_count);
    for (index, object) in descriptor.objects.iter().take(object_count).enumerate() {
        let fd = exported_fds[index]
            .take()
            .ok_or_else(|| anyhow::anyhow!("VA export returned an invalid fd"))?;
        objects.push(NativeDmaBufObject {
            fd,
            size: u64::from(object.size),
            modifier: object.modifier,
        });
    }
    anyhow::ensure!(
        expected_extent
            .is_none_or(|(width, height)| descriptor.width >= width && descriptor.height >= height),
        "VA export extent is smaller than the negotiated frame"
    );
    let planes = match format {
        #[cfg(feature = "backend-ffmpeg")]
        ExportFormat::Nv12Composed => {
            let layer = descriptor.layers[0];
            anyhow::ensure!(
                descriptor.fourcc == DRM_FORMAT_NV12
                    && descriptor.num_layers == 1
                    && layer.drm_format == DRM_FORMAT_NV12
                    && layer.num_planes == 2,
                "VA export is not a composed NV12 surface"
            );
            [plane(&descriptor, 0, 0), plane(&descriptor, 0, 1)]
        }
        ExportFormat::P010Composed => {
            let layer = descriptor.layers[0];
            anyhow::ensure!(
                descriptor.fourcc == DRM_FORMAT_P010
                    && descriptor.num_layers == 1
                    && layer.drm_format == DRM_FORMAT_P010
                    && layer.num_planes == 2,
                "VA export is not a composed P010 surface"
            );
            [plane(&descriptor, 0, 0), plane(&descriptor, 0, 1)]
        }
        ExportFormat::P010Separate => {
            anyhow::ensure!(
                descriptor.fourcc == DRM_FORMAT_P010
                    && descriptor.num_layers == 2
                    && descriptor.layers[0].drm_format == DRM_FORMAT_R16
                    && descriptor.layers[1].drm_format == DRM_FORMAT_GR1616
                    && descriptor.layers[0].num_planes == 1
                    && descriptor.layers[1].num_planes == 1,
                "VA export is not a separate-plane P010 surface"
            );
            [plane(&descriptor, 0, 0), plane(&descriptor, 1, 0)]
        }
    };
    anyhow::ensure!(
        planes
            .iter()
            .all(|plane| plane.object_index < objects.len() && plane.pitch > 0),
        "VA export references an invalid object or stride"
    );
    Ok(SurfaceLayout {
        objects: objects.into(),
        stride: planes[0].pitch as u32,
        planes,
        allocation_extent: Some((descriptor.width, descriptor.height)),
    })
}

fn plane(
    descriptor: &VaDrmPrimeDescriptor,
    layer_index: usize,
    plane_index: usize,
) -> NativeDmaBufPlane {
    let layer = descriptor.layers[layer_index];
    NativeDmaBufPlane {
        layer_index,
        object_index: layer.object_index[plane_index] as usize,
        offset: u64::from(layer.offset[plane_index]),
        pitch: u64::from(layer.pitch[plane_index]),
        drm_fourcc: layer.drm_format,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::IntoRawFd;

    fn p010_descriptor() -> VaDrmPrimeDescriptor {
        let mut descriptor = VaDrmPrimeDescriptor {
            fourcc: DRM_FORMAT_P010,
            width: 64,
            height: 32,
            num_objects: 1,
            num_layers: 2,
            ..Default::default()
        };
        descriptor.objects[0] = VaDrmPrimeObject {
            fd: std::fs::File::open("/dev/null").unwrap().into_raw_fd(),
            size: 6144,
            modifier: 0,
        };
        descriptor.layers[0] = VaDrmPrimeLayer {
            drm_format: DRM_FORMAT_R16,
            num_planes: 1,
            pitch: [128, 0, 0, 0],
            ..Default::default()
        };
        descriptor.layers[1] = VaDrmPrimeLayer {
            drm_format: DRM_FORMAT_GR1616,
            num_planes: 1,
            offset: [4096, 0, 0, 0],
            pitch: [128, 0, 0, 0],
            ..Default::default()
        };
        descriptor
    }

    #[test]
    fn separate_p010_layers_preserve_storage_and_pitch() {
        let layout = adopt_layout(
            p010_descriptor(),
            ExportFormat::P010Separate,
            Some((64, 32)),
        )
        .unwrap();
        assert_eq!(layout.objects.len(), 1);
        assert_eq!(layout.stride, 128);
        assert_eq!(layout.planes[0].drm_fourcc, DRM_FORMAT_R16);
        assert_eq!(layout.planes[1].drm_fourcc, DRM_FORMAT_GR1616);
        assert_eq!(layout.planes[1].offset, 4096);
        assert_eq!(layout.planes[1].layer_index, 1);
        assert_eq!(layout.allocation_extent, Some((64, 32)));
        assert!(
            adopt_layout(
                p010_descriptor(),
                ExportFormat::P010Separate,
                Some((64, 24))
            )
            .is_ok()
        );
    }

    #[test]
    fn separate_p010_rejects_incompatible_extent_and_object_reference() {
        assert!(
            adopt_layout(
                p010_descriptor(),
                ExportFormat::P010Separate,
                Some((64, 40))
            )
            .is_err()
        );
        let mut descriptor = p010_descriptor();
        descriptor.layers[1].object_index[0] = 1;
        assert!(adopt_layout(descriptor, ExportFormat::P010Separate, Some((64, 32))).is_err());
    }
}
