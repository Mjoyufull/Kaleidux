//! Retains imported decoder surfaces and bounded cached copy commands until queue completion.

#[path = "native_dmabuf_interop/copy.rs"]
mod copy;
#[path = "native_dmabuf_interop/import.rs"]
mod import;
#[path = "native_dmabuf_interop/linear.rs"]
mod linear;
#[path = "native_dmabuf_interop/retirement.rs"]
mod retirement;
#[path = "native_dmabuf_interop/sample.rs"]
mod sample;
#[path = "native_dmabuf_interop/source_cache.rs"]
mod source_cache;

use crate::video::{NativeDmaBufFrame, VideoFrameStorage};
use ash::vk;
use copy::raw_texture_handle;
use import::import_producer_fence;
use std::collections::HashMap;
use std::os::fd::{AsFd, FromRawFd, OwnedFd};
use std::sync::Arc;
use tracing::{debug, info};

struct CachedSource {
    // Views must be destroyed before the imported backing images.
    sampled: Option<sample::Binding>,
    imported: import::ImportedSource,
    last_used: u64,
    staging_destinations: Option<(vk::Image, vk::Image)>,
    // The bind group owns both destination views. GPU retirement therefore
    // retains their backing WGPU images even if the renderer replaces them.
    staging_bind_group: Option<Arc<wgpu::BindGroup>>,
    command_buffer: vk::CommandBuffer,
    fence: vk::Fence,
    acquire_semaphore: vk::Semaphore,
    producer_semaphore: vk::Semaphore,
    owner: Option<VideoFrameStorage>,
    has_submitted: bool,
    fence_in_flight: bool,
    reusable_command: bool,
    copy_mode: Option<CopyMode>,
    linear_bridge: Option<linear::LinearBridge>,
    syncobj_timelines: Option<(
        crate::video::drm_syncobj::DrmSyncobjTimeline,
        crate::video::drm_syncobj::DrmSyncobjTimeline,
    )>,
    next_sync_point: u64,
    last_release_point: Option<u64>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum CopyMode {
    WgpuStaging,
    LinearWayland,
    Sampled,
}

pub(super) struct NativeDmaBufInterop {
    device: ash::Device,
    physical: import::PhysicalDevice,
    external_memory_fd: ash::khr::external_memory_fd::Device,
    external_semaphore_fd: ash::khr::external_semaphore_fd::Device,
    queue: vk::Queue,
    queue_family_index: u32,
    command_pool: Arc<retirement::CommandPool>,
    drm_syncobj_device: Option<Arc<crate::video::drm_syncobj::DrmSyncobjDevice>>,
    sources: HashMap<u64, CachedSource>,
    active_session_id: Option<u64>,
    source_sequence: u64,
    sampling: Option<Arc<sample::Pipeline>>,
    pub(super) sample_rejected: bool,
}

impl NativeDmaBufInterop {
    pub(super) fn new(ctx: &Arc<super::WgpuContext>) -> anyhow::Result<Self> {
        // SAFETY: all copied handles remain owned by the live WGPU context.
        let raw = unsafe {
            ctx.device
                .as_hal::<wgpu_hal::vulkan::Api, _, _>(|hal_device| {
                    let hal_device =
                        hal_device.ok_or_else(|| anyhow::anyhow!("WGPU is not using Vulkan"))?;
                    let instance = hal_device.shared_instance().raw_instance().clone();
                    let device = hal_device.raw_device().clone();
                    Ok::<_, anyhow::Error>((
                        import::PhysicalDevice {
                            instance: instance.clone(),
                            handle: hal_device.raw_physical_device(),
                        },
                        ash::khr::external_memory_fd::Device::new(&instance, &device),
                        ash::khr::external_semaphore_fd::Device::new(&instance, &device),
                        device,
                        hal_device.raw_queue(),
                        hal_device.queue_family_index(),
                    ))
                })
                .ok_or_else(|| anyhow::anyhow!("WGPU core Vulkan device is unavailable"))??
        };
        let (
            physical,
            external_memory_fd,
            external_semaphore_fd,
            device,
            queue,
            queue_family_index,
        ) = raw;

        let command_pool_info = vk::CommandPoolCreateInfo::default()
            .flags(vk::CommandPoolCreateFlags::RESET_COMMAND_BUFFER)
            .queue_family_index(queue_family_index);
        // SAFETY: the queue family belongs to this live logical device.
        let command_pool = unsafe { device.create_command_pool(&command_pool_info, None) }
            .map_err(|error| anyhow::anyhow!("creating native DMA-BUF command pool: {error:?}"))?;
        info!(
            "[NATIVE-IMPORT] Vulkan DMA-BUF single-GPU-copy engine ready queue_family={} command_cache=per-surface",
            queue_family_index
        );
        let drm_syncobj_device =
            match crate::video::drm_syncobj::DrmSyncobjDevice::open_render_node() {
                Ok(device) => {
                    info!(
                        "[NATIVE-SYNC] DRM timeline syncobj support ready on {}",
                        device.path()
                    );
                    Some(device)
                }
                Err(error) => {
                    debug!("[NATIVE-SYNC] DRM timeline syncobj unavailable: {error:#}");
                    None
                }
            };
        let command_pool = Arc::new(retirement::CommandPool {
            handle: command_pool,
            context: ctx.clone(),
            device: device.clone(),
            access: parking_lot::Mutex::new(()),
            pending_sources: std::sync::atomic::AtomicUsize::new(0),
        });
        Ok(Self {
            device,
            physical,
            external_memory_fd,
            external_semaphore_fd,
            queue,
            queue_family_index,
            command_pool,
            drm_syncobj_device,
            sources: HashMap::new(),
            active_session_id: None,
            source_sequence: 0,
            sampling: None,
            sample_rejected: false,
        })
    }

    pub(super) fn copy_yuv_to_staging(
        &mut self,
        ctx: &super::WgpuContext,
        descriptor: &NativeDmaBufFrame,
        session_id: u64,
        owner: VideoFrameStorage,
        y_destination: &wgpu::Texture,
        uv_destination: &wgpu::Texture,
        staging_bind_group: &Arc<wgpu::BindGroup>,
        width: u32,
        height: u32,
    ) -> anyhow::Result<bool> {
        if self.active_session_id != Some(session_id) {
            self.clear_sources()?;
            self.active_session_id = Some(session_id);
        }
        self.reap_completed();
        let key = import::descriptor_key(descriptor, width, height, false);
        let cache_hit = self.sources.contains_key(&key);
        self.prepare_source_slot(key)?;
        if !cache_hit {
            let source = self.import_cached_source(descriptor, width, height, false)?;
            debug!(
                "[NATIVE-IMPORT] imported surface={} key={key:#x} layers={}",
                descriptor.surface_id,
                source.imported.layers.len()
            );
            self.sources.insert(key, source);
        }

        let y_destination = raw_texture_handle(y_destination)?;
        let uv_destination = raw_texture_handle(uv_destination)?;
        let source = self
            .sources
            .get_mut(&key)
            .expect("native DMA-BUF source was inserted above");

        source.select_copy_mode(CopyMode::WgpuStaging);
        let destinations = (y_destination, uv_destination);
        if source.staging_destinations != Some(destinations) {
            source.staging_destinations = Some(destinations);
            source.reusable_command = false;
        }

        // Decoder pools normally rotate across several surfaces, so this fence
        // is already signaled by the time the same surface returns. Retaining
        // the AVFrame owner until then prevents decoder reuse during the copy.
        unsafe {
            if source.fence_in_flight {
                self.device
                    .wait_for_fences(std::slice::from_ref(&source.fence), true, 100_000_000)
                    .map_err(|error| anyhow::anyhow!("waiting for DMA-BUF surface: {error:?}"))?;
                source.owner = None;
            }
            self.device
                .reset_fences(std::slice::from_ref(&source.fence))
                .map_err(|error| anyhow::anyhow!("resetting DMA-BUF copy fence: {error:?}"))?;
            source.fence_in_flight = false;
        }

        // The previous copy's fence was checked above. Keep its replacement
        // destinations alive before recording and submitting another copy.
        if source
            .staging_bind_group
            .as_ref()
            .is_none_or(|previous| !Arc::ptr_eq(previous, staging_bind_group))
        {
            source.staging_bind_group = Some(staging_bind_group.clone());
        }

        // Imported producer contents enter in GENERAL. The linear-copy target
        // needs its first-write layout only once; record again after that
        // initialization, then reuse until staging destinations change.
        if !source.reusable_command {
            let _pool_access = self.command_pool.access.lock();
            if source.has_submitted {
                // SAFETY: the per-surface fence was awaited above.
                unsafe {
                    self.device
                        .reset_command_buffer(
                            source.command_buffer,
                            vk::CommandBufferResetFlags::empty(),
                        )
                        .map_err(|error| {
                            anyhow::anyhow!("resetting DMA-BUF command buffer: {error:?}")
                        })?;
                }
            }
            copy::record_copy(
                &self.device,
                self.queue_family_index,
                &mut source.imported,
                source.command_buffer,
                y_destination,
                uv_destination,
                width,
                height,
            )?;
            source.reusable_command = source.has_submitted;
            source.has_submitted = true;
        }
        let wait_for_producer = import_producer_fence(
            &self.external_semaphore_fd,
            source.producer_semaphore,
            descriptor.acquire_fence.as_deref(),
        )?;
        let wait_semaphores = [source.producer_semaphore];
        let wait_stages = [vk::PipelineStageFlags::TRANSFER];
        let mut submit =
            vk::SubmitInfo::default().command_buffers(std::slice::from_ref(&source.command_buffer));
        if wait_for_producer {
            submit = submit
                .wait_semaphores(&wait_semaphores)
                .wait_dst_stage_mask(&wait_stages);
        }
        let result = ctx.with_raw_queue_lock(|| {
            // SAFETY: access to WGPU's raw queue is serialized by queue_lock;
            // all resources referenced by the command are retained below.
            unsafe {
                self.device
                    .queue_submit(self.queue, std::slice::from_ref(&submit), source.fence)
            }
        });
        result.map_err(|error| anyhow::anyhow!("submitting DMA-BUF plane copy: {error:?}"))?;
        source.fence_in_flight = true;
        source.owner = Some(owner);
        Ok(cache_hit)
    }

    pub(super) fn copy_nv12_to_linear_wayland(
        &mut self,
        ctx: &super::WgpuContext,
        descriptor: &NativeDmaBufFrame,
        session_id: u64,
        owner: VideoFrameStorage,
        width: u32,
        height: u32,
        drm_syncobj: bool,
        explicit_sync: bool,
    ) -> anyhow::Result<Option<(NativeDmaBufFrame, bool)>> {
        if self.active_session_id != Some(session_id) {
            self.clear_sources()?;
            self.active_session_id = Some(session_id);
        }
        self.reap_completed();
        let key = import::descriptor_key(descriptor, width, height, false);
        let cache_hit = self.sources.contains_key(&key);
        self.prepare_source_slot(key)?;
        if !cache_hit {
            let source = self.import_cached_source(descriptor, width, height, false)?;
            self.sources.insert(key, source);
        }
        let source = self.sources.get_mut(&key).expect("source inserted above");
        if source.linear_bridge.is_none() {
            source.linear_bridge = Some(linear::LinearBridge::create(
                &self.device,
                &self.external_memory_fd,
                width,
                height,
            )?);
            debug!(
                "[NATIVE-IMPORT] allocated persistent linear Wayland NV12 bridge for decoder surface={} size={}x{}",
                descriptor.surface_id, width, height
            );
        }
        source.select_copy_mode(CopyMode::LinearWayland);
        let asynchronous = drm_syncobj || explicit_sync;
        if drm_syncobj {
            let device = self
                .drm_syncobj_device
                .as_ref()
                .ok_or_else(|| anyhow::anyhow!("DRM timeline syncobj device is unavailable"))?;
            source.ensure_syncobj_timelines(device)?;
            if let Some(point) = source.last_release_point {
                let (_, release) = source
                    .syncobj_timelines
                    .as_ref()
                    .expect("timelines initialized above");
                if !release.is_signaled(point) {
                    // This is ordinary compositor back-pressure, not an import
                    // capability failure. Let this frame use the composed path
                    // without permanently disabling decoder-surface export.
                    return Ok(None);
                }
            }
        }
        source.try_reset(&self.device, asynchronous)?;

        if !source.reusable_command {
            let _pool_access = self.command_pool.access.lock();
            if source.has_submitted {
                unsafe {
                    self.device
                        .reset_command_buffer(
                            source.command_buffer,
                            vk::CommandBufferResetFlags::empty(),
                        )
                        .map_err(|error| {
                            anyhow::anyhow!("resetting linear bridge command buffer: {error:?}")
                        })?;
                }
            }
            copy::record_copy_to_linear(
                &self.device,
                self.queue_family_index,
                &mut source.imported,
                source.command_buffer,
                source
                    .linear_bridge
                    .as_mut()
                    .expect("linear bridge created above"),
                width,
                height,
            )?;
            source.reusable_command = source.has_submitted;
            source.has_submitted = true;
        }
        let signal_semaphores = [source.acquire_semaphore];
        let wait_for_producer = import_producer_fence(
            &self.external_semaphore_fd,
            source.producer_semaphore,
            descriptor.acquire_fence.as_deref(),
        )?;
        let wait_semaphores = [source.producer_semaphore];
        let wait_stages = [vk::PipelineStageFlags::TRANSFER];
        let mut submit =
            vk::SubmitInfo::default().command_buffers(std::slice::from_ref(&source.command_buffer));
        if wait_for_producer {
            submit = submit
                .wait_semaphores(&wait_semaphores)
                .wait_dst_stage_mask(&wait_stages);
        }
        if asynchronous {
            submit = submit.signal_semaphores(&signal_semaphores);
        }
        ctx.with_raw_queue_lock(|| unsafe {
            self.device
                .queue_submit(self.queue, std::slice::from_ref(&submit), source.fence)
        })
        .map_err(|error| anyhow::anyhow!("submitting linear bridge copy: {error:?}"))?;
        source.fence_in_flight = true;
        source.owner = Some(owner);
        let acquire_fence = if asynchronous {
            let fd_info = vk::SemaphoreGetFdInfoKHR::default()
                .semaphore(source.acquire_semaphore)
                .handle_type(vk::ExternalSemaphoreHandleTypeFlags::SYNC_FD);
            let fd = unsafe { self.external_semaphore_fd.get_semaphore_fd(&fd_info) }.map_err(
                |error| anyhow::anyhow!("exporting linear bridge acquire fence: {error:?}"),
            )?;
            // SAFETY: vkGetSemaphoreFdKHR returned a new descriptor owned by
            // the caller. SYNC_FD export transfers the temporary payload, so
            // the binary semaphore can be signaled again on its next use.
            Some(unsafe { OwnedFd::from_raw_fd(fd) })
        } else {
            // Explicit synchronization is optional. Preserve the known-correct
            // CPU fence fallback when the compositor does not expose it.
            unsafe {
                self.device
                    .wait_for_fences(std::slice::from_ref(&source.fence), true, 100_000_000)
            }
            .map_err(|error| anyhow::anyhow!("waiting for linear bridge copy: {error:?}"))?;
            source.owner = None;
            None
        };
        let mut bridged = source
            .linear_bridge
            .as_ref()
            .expect("linear bridge retained")
            .descriptor();
        if drm_syncobj {
            let point = source.next_sync_point;
            source.next_sync_point = source.next_sync_point.wrapping_add(1).max(1);
            let (acquire, release) = source
                .syncobj_timelines
                .as_ref()
                .expect("timelines initialized above");
            acquire.import_sync_file_at(
                acquire_fence
                    .as_ref()
                    .expect("asynchronous submit exported a fence")
                    .as_fd(),
                point,
            )?;
            source.last_release_point = Some(point);
            bridged.drm_syncobj = Some(crate::video::DrmSyncobjFrame {
                acquire_timeline: acquire.clone(),
                acquire_point: point,
                release_timeline: release.clone(),
                release_point: point,
            });
            bridged.acquire_fence = None;
        } else {
            bridged.acquire_fence = acquire_fence.map(Arc::new);
        }
        Ok(Some((bridged, cache_hit)))
    }
}

impl Drop for NativeDmaBufInterop {
    fn drop(&mut self) {
        let _ = self.clear_sources();
    }
}
