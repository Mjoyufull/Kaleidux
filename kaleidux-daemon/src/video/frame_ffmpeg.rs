//! Retains ref-counted FFmpeg software planes until the uploader has read them.

use super::{CpuPlane, VideoFrame, VideoFrameFormat, VideoFrameStorage};
use ffmpeg_next::{ffi, format::Pixel, util::frame::video::Video};

pub struct FfmpegCpuFrame {
    video: Video,
    plane_spans: [usize; 3],
}

impl FfmpegCpuFrame {
    pub(super) fn planes<const N: usize>(&self) -> Option<[CpuPlane<'_>; N]> {
        let spans = self.plane_spans.get(..N)?;
        if spans.contains(&0) {
            return None;
        }
        Some(std::array::from_fn(|index| {
            // SAFETY: plane_span validated the bounds and tight layout. The
            // owning Video retains the initialized, immutable image bytes.
            let pixels = unsafe {
                std::slice::from_raw_parts((*self.video.as_ptr()).data[index], spans[index])
            };
            CpuPlane {
                pixels,
                offset: 0,
                stride: self.video.stride(index) as u32,
            }
        }))
    }

    pub(super) fn byte_len(&self) -> usize {
        self.plane_spans.iter().sum()
    }
}

pub(in crate::video) fn retain_software_frame(
    mut video: Video,
    session_id: u64,
    pts_ns: Option<u64>,
    duration_ns: Option<u64>,
    color: super::VideoColorMetadata,
    geometry: super::VideoGeometry,
) -> Result<VideoFrame, Video> {
    let (width, height) = (video.width(), video.height());
    let (uv_width, uv_height) = (width.div_ceil(2), height.div_ceil(2));
    if width == 0 || height == 0 {
        return Err(video);
    }

    let plane_count = video.planes();
    let stride = |plane| {
        if plane < plane_count {
            u32::try_from(video.stride(plane)).unwrap_or(0)
        } else {
            0
        }
    };
    let y_stride = stride(0);
    let uv_stride = stride(1);
    let v_stride = stride(2);
    let (format, row_layouts) = match video.format() {
        Pixel::NV12 => (
            VideoFrameFormat::Nv12 {
                y_stride,
                uv_offset: 0,
                uv_stride,
            },
            [
                (width, height),
                (uv_width.saturating_mul(2), uv_height),
                (0, 0),
            ],
        ),
        Pixel::YUV420P | Pixel::YUVJ420P => (
            VideoFrameFormat::I420 {
                y_stride,
                u_offset: 0,
                u_stride: uv_stride,
                v_offset: 0,
                v_stride,
            },
            [
                (width, height),
                (uv_width, uv_height),
                (uv_width, uv_height),
            ],
        ),
        Pixel::P010LE if crate::video::p010_sampling_supported() == Some(true) => (
            VideoFrameFormat::P010 {
                y_stride,
                uv_offset: 0,
                uv_stride,
            },
            [
                (width.saturating_mul(2), height),
                (uv_width.saturating_mul(4), uv_height),
                (0, 0),
            ],
        ),
        _ => return Err(video),
    };
    let mut plane_spans = [0; 3];
    for (index, (row_bytes, rows)) in row_layouts
        .into_iter()
        .enumerate()
        .filter(|(_, (bytes, _))| *bytes > 0)
    {
        let Some(span) = plane_span(&mut video, index, row_bytes, rows) else {
            return Err(video);
        };
        plane_spans[index] = span;
    }

    Ok(VideoFrame {
        storage: VideoFrameStorage::FfmpegCpu(std::sync::Arc::new(FfmpegCpuFrame {
            video,
            plane_spans,
        })),
        width,
        height,
        stride: y_stride,
        format,
        session_id,
        pts_ns,
        duration_ns,
        color,
        geometry,
    })
}

fn plane_span(video: &mut Video, index: usize, row_bytes: u32, rows: u32) -> Option<usize> {
    // SAFETY: AVFrame is exclusively borrowed and each index is a validated
    // plane of the selected software format. The buffer retains its allocation.
    unsafe {
        let raw = video.as_mut_ptr();
        let stride = u32::try_from((*raw).linesize[index]).ok()?;
        // Some decoder allocators leave row padding uninitialized. Only
        // expose visible pixels in the borrowed slice.
        if stride != row_bytes {
            return None;
        }
        let plane = (*raw).data[index];
        let buffer = ffi::av_frame_get_plane_buffer(raw, index as i32).as_ref()?;
        if plane.is_null() || buffer.data.is_null() {
            return None;
        }
        let offset = (plane as usize).checked_sub(buffer.data as usize)?;
        let bytes = u64::from(stride) * u64::from(rows - 1) + u64::from(row_bytes);
        let bytes = usize::try_from(bytes).ok()?;
        (bytes <= isize::MAX as usize && offset.checked_add(bytes)? <= buffer.size).then_some(bytes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retains_tight_software_planes_without_copying_pixels() {
        let mut decoded = Video::new(Pixel::YUV420P, 64, 27);
        decoded.data_mut(0).fill(41);
        decoded.data_mut(1).fill(68);
        decoded.data_mut(2).fill(96);
        let pointers = [0, 1, 2].map(|plane| decoded.data(plane).as_ptr());
        let pitches = [0, 1, 2].map(|plane| decoded.stride(plane));
        let frame = retain_software_frame(
            decoded,
            1,
            None,
            None,
            super::super::VideoColorMetadata::default(),
            super::super::VideoGeometry::for_dimensions(64, 27),
        )
        .ok()
        .expect("tightly packed I420 should retain its original planes");
        let VideoFrameStorage::FfmpegCpu(storage) = frame.storage else {
            panic!("expected original FFmpeg frame");
        };
        let planes = storage.planes::<3>().expect("three readable planes");
        for (index, (rows, width, value)) in [(27, 64, 41), (14, 32, 68), (14, 32, 96)]
            .into_iter()
            .enumerate()
        {
            let plane = &planes[index];
            assert_eq!(plane.pixels.as_ptr(), pointers[index]);
            assert_eq!(plane.stride as usize, pitches[index]);
            assert_eq!(plane.pixels.len(), (rows - 1) * pitches[index] + width);
            assert!(plane.pixels.iter().all(|byte| *byte == value));
        }
    }

    #[test]
    fn retains_nv12_with_two_planes() {
        let decoded = Video::new(Pixel::NV12, 64, 26);
        let frame = retain_software_frame(
            decoded,
            1,
            None,
            None,
            super::super::VideoColorMetadata::default(),
            super::super::VideoGeometry::for_dimensions(64, 26),
        )
        .ok()
        .expect("NV12 needs only two source planes");
        let VideoFrameStorage::FfmpegCpu(storage) = frame.storage else {
            panic!("expected original FFmpeg frame");
        };
        assert!(storage.planes::<2>().is_some());
        assert!(storage.planes::<3>().is_none());
    }
}
