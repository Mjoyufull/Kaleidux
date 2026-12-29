use super::{CUDA_SUCCESS, CUcontext, CUresult, CUstream, CudaInterop, cuda_err};
use crate::video::{NativeCudaFrame, VideoFrame, VideoFrameStorage};
use std::ptr::NonNull;
use std::sync::{Arc, OnceLock};
use tracing::error;

type Event = *mut std::ffi::c_void;
type Create = unsafe extern "C" fn(*mut Event, u32) -> CUresult;
type Record = unsafe extern "C" fn(Event, CUstream) -> CUresult;
type Wait = unsafe extern "C" fn(CUstream, Event, u32) -> CUresult;
type Destroy = unsafe extern "C" fn(Event) -> CUresult;
type StreamContext = unsafe extern "C" fn(CUstream, *mut CUcontext) -> CUresult;

type GstMemory = *mut gstreamer::ffi::GstMemory;
type GstStream = *mut std::ffi::c_void;
type IsCudaMemory = unsafe extern "C" fn(GstMemory) -> i32;
type GetGstStream = unsafe extern "C" fn(GstMemory) -> GstStream;
type GetCudaStream = unsafe extern "C" fn(GstStream) -> CUstream;
type SyncCudaMemory = unsafe extern "C" fn(GstMemory);

struct GstCudaFns {
    _library: libloading::Library,
    is_cuda: IsCudaMemory,
    get_stream: GetGstStream,
    stream_handle: GetCudaStream,
    sync: SyncCudaMemory,
}

impl GstCudaFns {
    fn load() -> Result<Self, String> {
        // SAFETY: the GStreamer CUDA library is located by its normal system
        // soname. It is retained for the lifetime of these public API pointers.
        unsafe {
            let library = libloading::Library::new("libgstcuda-1.0.so.0")
                .map_err(|error| error.to_string())?;
            Ok(Self {
                is_cuda: load_fn!(library, b"gst_is_cuda_memory\0"),
                get_stream: load_fn!(library, b"gst_cuda_memory_get_stream\0"),
                stream_handle: load_fn!(library, b"gst_cuda_stream_get_handle\0"),
                sync: load_fn!(library, b"gst_cuda_memory_sync\0"),
                _library: library,
            })
        }
    }
}

static GST_CUDA_FNS: OnceLock<Result<GstCudaFns, String>> = OnceLock::new();

pub(super) struct SourceEventFns {
    create: Create,
    record: Record,
    wait: Wait,
    destroy: Destroy,
    stream_context: Option<StreamContext>,
}

impl SourceEventFns {
    pub(super) unsafe fn load(library: &libloading::Library) -> Result<Self, String> {
        // SAFETY: these are the CUDA driver signatures; the parent retains Library.
        unsafe {
            Ok(Self {
                create: load_fn!(library, b"cuEventCreate\0"),
                record: load_fn!(library, b"cuEventRecord\0"),
                wait: load_fn!(library, b"cuStreamWaitEvent\0"),
                destroy: load_fn!(library, b"cuEventDestroy_v2\0"),
                stream_context: library
                    .get::<StreamContext>(b"cuStreamGetCtx\0")
                    .ok()
                    .map(|symbol| *symbol),
            })
        }
    }

    pub(super) fn free(&self, event: Option<NonNull<std::ffi::c_void>>) {
        if let Some(event) = event {
            // SAFETY: The parent owns this event and has made its context current.
            unsafe { (self.destroy)(event.as_ptr()) };
        }
    }
}

impl CudaInterop {
    /// Order our copies after the decoder's producer stream.
    pub fn wait_for_source(&self, source: &CudaMapGuard) -> Result<(), String> {
        match source {
            CudaMapGuard::Native(frame) => {
                if frame.context == 0 || frame.context != self.ctx as usize {
                    return Err(
                        "NVDEC source does not match the renderer CUDA primary context".into(),
                    );
                }
                self.wait_for_stream(frame.stream as CUstream)
            }
            CudaMapGuard::Gstreamer { buffer, .. } => self.wait_for_gstreamer(buffer),
        }
    }

    fn wait_for_gstreamer(&self, buffer: &gstreamer::Buffer) -> Result<(), String> {
        let (major, minor, _, _) = gstreamer::version();
        if (major, minor) < (1, 24) {
            // GStreamer 1.22 synchronizes CUDA memory during mapping. Newer
            // versions leave producer-stream synchronization to the caller.
            return Ok(());
        }
        let api = GST_CUDA_FNS
            .get_or_init(GstCudaFns::load)
            .as_ref()
            .map_err(|error| error.clone())?;
        for memory in buffer.iter_memories() {
            let pointer = memory.as_ptr() as GstMemory;
            // SAFETY: the retained GstBuffer owns each GstMemory, which remains
            // valid through these calls. The CUDA type is checked before use.
            unsafe {
                if (api.is_cuda)(pointer) == 0 {
                    return Err("CUDA buffer contains a non-CUDA memory allocation".into());
                }
                let stream = (api.get_stream)(pointer);
                if !stream.is_null() {
                    let handle = (api.stream_handle)(stream);
                    if !handle.is_null() && self.stream_belongs_to_context(handle)? {
                        self.wait_for_stream(handle)?;
                        continue;
                    }
                }
                // An absent/default stream or a foreign CUDA context cannot
                // safely record our reusable event. Let GstCUDA synchronize
                // that memory using its own context and stream.
                (api.sync)(pointer);
            }
        }
        Ok(())
    }

    fn stream_belongs_to_context(&self, stream: CUstream) -> Result<bool, String> {
        let Some(get_context) = self.source_events.stream_context else {
            return Ok(false);
        };
        let _state = self.op_lock.lock();
        self.push_context()?;
        let mut context = std::ptr::null_mut();
        // SAFETY: the producer stream is retained by its mapped GstMemory.
        let result = unsafe { get_context(stream, &mut context) };
        Ok(result == CUDA_SUCCESS && context == self.ctx)
    }

    fn wait_for_stream(&self, stream: CUstream) -> Result<(), String> {
        let mut state = self.op_lock.lock();
        self.push_context()?;
        // SAFETY: both streams and the lazily allocated event have this
        // primary context. The lock keeps record and wait paired. Previously
        // enqueued waits keep the event state captured at their own call.
        unsafe {
            let event = if let Some(event) = state.source_event {
                event
            } else {
                let mut event = std::ptr::null_mut();
                let result = (self.source_events.create)(&mut event, 2); // DISABLE_TIMING
                if result != CUDA_SUCCESS {
                    return Err(cuda_err("cuEventCreate(source)", result));
                }
                let event = NonNull::new(event).ok_or("CUDA returned an empty producer event")?;
                state.source_event = Some(event);
                event
            };
            let result = (self.source_events.record)(event.as_ptr(), stream);
            if result != CUDA_SUCCESS {
                return Err(cuda_err("cuEventRecord(source)", result));
            }
            let result = (self.source_events.wait)(self.stream, event.as_ptr(), 0);
            if result != CUDA_SUCCESS {
                return Err(cuda_err("cuStreamWaitEvent(source)", result));
            }
        }
        Ok(())
    }
}

pub enum CudaMapGuard {
    Gstreamer {
        buffer: gstreamer::Buffer,
        map: gstreamer::ffi::GstMapInfo,
        single_memory: bool,
    },
    Native(Arc<NativeCudaFrame>),
}

// SAFETY: each variant retains its allocation. Device pointers are opaque and
// all copy operations are serialized by CudaInterop, with producer dependencies.
unsafe impl Send for CudaMapGuard {}

impl CudaMapGuard {
    pub fn device_ptr(&self) -> u64 {
        match self {
            Self::Gstreamer { map, .. } => map.data as u64,
            Self::Native(frame) => frame.device_ptr,
        }
    }
}

impl Drop for CudaMapGuard {
    fn drop(&mut self) {
        if let Self::Gstreamer {
            map,
            buffer,
            single_memory,
        } = self
        {
            // SAFETY: each successful map is unmapped once while its buffer is live.
            unsafe {
                if *single_memory {
                    gstreamer::ffi::gst_memory_unmap(map.memory, map);
                } else {
                    gstreamer::ffi::gst_buffer_unmap(buffer.as_mut_ptr(), map);
                }
            }
        }
    }
}

pub fn map_frame_cuda(frame: &VideoFrame) -> Option<CudaMapGuard> {
    if let VideoFrameStorage::Native(owner) = &frame.storage {
        return owner
            .clone()
            .downcast::<NativeCudaFrame>()
            .ok()
            .map(CudaMapGuard::Native);
    }
    let buffer = frame.storage.gstreamer_buffer()?;
    // Do not ask GstBuffer to merge or replace memories on each render. The
    // zero-copy layout describes one packed NV12 device allocation.
    let single_memory = buffer.n_memory() == 1;
    // SAFETY: the retained buffer owns this memory throughout the map.
    unsafe {
        let mut map = std::mem::zeroed::<gstreamer::ffi::GstMapInfo>();
        let flags = gstreamer::ffi::GST_MAP_READ | (1 << 17); // GST_MAP_CUDA
        let mapped = if single_memory {
            let memory = buffer.peek_memory(0).as_ptr() as *mut gstreamer::ffi::GstMemory;
            gstreamer::ffi::gst_memory_map(memory, &mut map, flags)
        } else {
            gstreamer::ffi::gst_buffer_map(buffer.as_mut_ptr(), &mut map, flags)
        };
        if mapped == 0 {
            error!("[CUDA] CUDA buffer map failed");
            return None;
        }
        let guard = CudaMapGuard::Gstreamer {
            buffer: buffer.clone(),
            map,
            single_memory,
        };
        (!map.data.is_null() && map.size >= frame.storage.byte_len()).then_some(guard)
    }
}
