use super::capabilities::{
    HardwareDecoderChoice, codec_hardware_choices, create_device, pixel_format_name,
};
use ffmpeg_next as ffmpeg;
use ffmpeg_next::ffi;
use std::ptr;
use tracing::{debug, info};

pub(super) struct DecoderInstance {
    pub(super) decoder: ffmpeg::decoder::Video,
    pub(super) hardware: Option<HardwareDecoderChoice>,
    pub(super) direct_nvdec_output: bool,
    _format_selection: Option<Box<HardwareFormatSelection>>,
}

struct HardwareFormatSelection {
    pixel_format: ffi::AVPixelFormat,
    export_attempted: bool,
}

// SAFETY: the hardware format value is immutable after decoder creation. The
// decoder invokes get_format synchronously on its owner thread and is dropped
// before the boxed selection allocation.
unsafe impl Send for HardwareFormatSelection {}

impl HardwareFormatSelection {
    fn new(choice: HardwareDecoderChoice) -> Box<Self> {
        Box::new(Self {
            pixel_format: choice.pixel_format,
            export_attempted: false,
        })
    }
}

pub(super) fn open_decoder(
    parameters: ffmpeg::codec::Parameters,
    stream_time_base: ffmpeg::Rational,
    rejected: &[super::capabilities::NativeDecoderApi],
    direct_nvdec: bool,
) -> anyhow::Result<DecoderInstance> {
    let codec = ffmpeg::decoder::find(parameters.id()).ok_or(ffmpeg::Error::DecoderNotFound)?;
    for (hardware_codec, choice) in hardware_decoder_choices(parameters.id()) {
        if !rejected.contains(&choice.api) {
            let direct_output = direct_nvdec
                && choice.api == super::capabilities::NativeDecoderApi::Nvdec
                && super::decode::surface_export_enabled(choice.api);
            let opened = open_hardware_decoder(
                &parameters, hardware_codec, stream_time_base, choice, direct_output,
            ).or_else(|error| {
                if !direct_output {
                    return Err(error);
                }
                debug!("[NATIVE-CAPS] direct NVDEC output could not initialize ({error:#}); retrying with copied surfaces");
                open_hardware_decoder(&parameters, hardware_codec, stream_time_base, choice, false)
            });
            match opened {
                Ok(decoder) => return Ok(decoder),
                Err(error) => debug!(
                    "[NATIVE-CAPS] candidate={} preferred={} rejected={error:#}",
                    choice.api.label(),
                    choice.api.preferred_tier().label()
                ),
            }
        }
    }

    let mut context = ffmpeg::codec::context::Context::from_parameters(parameters)?;
    context.set_threading(ffmpeg::codec::threading::Config {
        kind: ffmpeg::codec::threading::Type::Frame,
        count: software_decode_threads(),
    });
    let mut decoder = context.decoder();
    decoder.set_packet_time_base(stream_time_base);
    Ok(DecoderInstance {
        decoder: decoder.open_as(codec)?.video()?,
        hardware: None,
        direct_nvdec_output: false,
        _format_selection: None,
    })
}

fn hardware_decoder_choices(id: ffmpeg::codec::Id) -> Vec<(ffmpeg::Codec, HardwareDecoderChoice)> {
    let mut opaque = ptr::null_mut();
    let mut candidates = Vec::new();
    loop {
        // SAFETY: FFmpeg owns the immutable registry; the iteration cursor is
        // local, and returned codec descriptors have process lifetime.
        let pointer = unsafe { ffi::av_codec_iterate(&mut opaque) };
        if pointer.is_null() {
            break;
        }
        // SAFETY: the non-null static descriptor came from av_codec_iterate.
        let candidate = unsafe { ffmpeg::Codec::wrap(pointer) };
        if candidate.id() != id || unsafe { ffi::av_codec_is_decoder(pointer) } == 0 {
            continue;
        }
        for choice in codec_hardware_choices(pointer) {
            candidates.push((candidate, choice));
        }
    }
    candidates.sort_by_key(|(_, choice)| super::capabilities::choice_priority(choice.api));
    candidates
}

fn open_hardware_decoder(
    parameters: &ffmpeg::codec::Parameters,
    codec: ffmpeg::Codec,
    stream_time_base: ffmpeg::Rational,
    choice: HardwareDecoderChoice,
    direct_nvdec_output: bool,
) -> anyhow::Result<DecoderInstance> {
    let mut device = create_device(choice).map_err(anyhow::Error::msg)?;
    let mut selection = HardwareFormatSelection::new(choice);
    let mut context = match ffmpeg::codec::context::Context::from_parameters(parameters.clone()) {
        Ok(context) => context,
        Err(error) => {
            super::capabilities::unref_device(&mut device);
            return Err(error.into());
        }
    };
    context.set_threading(ffmpeg::codec::threading::Config {
        // Hardware decode is already asynchronous in the device driver. A
        // one-worker FFmpeg frame-thread wrapper only adds packet/frame queue
        // bookkeeping around that driver submission on low-power GPUs.
        kind: ffmpeg::codec::threading::Type::None,
        count: 1,
    });
    // SAFETY: the context owns the device reference after assignment. The
    // boxed format selection has a stable address and is stored beside the
    // opened decoder until the context is destroyed.
    unsafe {
        let context_ptr = context.as_mut_ptr();
        (*context_ptr).hw_device_ctx = device;
        device = ptr::null_mut();
        (*context_ptr).opaque =
            selection.as_mut() as *mut HardwareFormatSelection as *mut std::ffi::c_void;
        (*context_ptr).get_format = Some(select_hardware_format);
        if direct_nvdec_output {
            // FFmpeg's copied-output path inserts an extra device copy. The
            // direct path retains the decoder surface through its AVFrame.
            // Reserve room for the mailbox, preroll and CUDA copy leases.
            (*context_ptr).hwaccel_flags |= ffi::AV_HWACCEL_FLAG_UNSAFE_OUTPUT;
            (*context_ptr).extra_hw_frames = 4;
        }
    }
    debug_assert!(device.is_null());
    let mut decoder = context.decoder();
    decoder.set_packet_time_base(stream_time_base);
    let decoder = decoder.open_as(codec)?.video()?;
    info!(
        "[NATIVE-CAPS] selected={} hw_format={} preferred={} current_bridge={} direct_nvdec_output={}",
        choice.api.label(),
        pixel_format_name(choice.pixel_format),
        choice.api.preferred_tier().label(),
        super::decode::selected_tier(Some(choice)).label(),
        direct_nvdec_output
    );
    Ok(DecoderInstance {
        decoder,
        hardware: Some(choice),
        direct_nvdec_output,
        _format_selection: Some(selection),
    })
}

unsafe extern "C" fn select_hardware_format(
    context: *mut ffi::AVCodecContext,
    formats: *const ffi::AVPixelFormat,
) -> ffi::AVPixelFormat {
    if context.is_null() || formats.is_null() {
        return ffi::AVPixelFormat::AV_PIX_FMT_NONE;
    }
    // SAFETY: the opaque pointer is installed before avcodec_open2 and the
    // terminated format list is owned by FFmpeg for this callback.
    let selection = unsafe { &mut *((*context).opaque as *mut HardwareFormatSelection) };
    let mut candidate = formats;
    loop {
        // SAFETY: FFmpeg terminates the array with AV_PIX_FMT_NONE.
        let format = unsafe { *candidate };
        if format == ffi::AVPixelFormat::AV_PIX_FMT_NONE {
            return format;
        }
        if format == selection.pixel_format {
            if format == ffi::AVPixelFormat::AV_PIX_FMT_VULKAN
                && !selection.export_attempted
                && super::decode::surface_export_enabled(
                    super::capabilities::NativeDecoderApi::VulkanVideo,
                )
            {
                selection.export_attempted = true;
                // SAFETY: the C shim uses installed FFmpeg/Vulkan headers and
                // owns its pool reference until it transfers it to this context.
                let result = unsafe { kld_vulkan_export_frames(context) };
                if result < 0 {
                    tracing::debug!(
                        "[NATIVE-PATH] Vulkan modifier pool unavailable: {result}; retaining default pool"
                    );
                }
            }
            return format;
        }
        // SAFETY: the current entry was not the terminator.
        candidate = unsafe { candidate.add(1) };
    }
}

unsafe extern "C" {
    fn kld_vulkan_export_frames(context: *mut ffi::AVCodecContext) -> i32;
}

fn software_decode_threads() -> usize {
    std::env::var("KLD_NATIVE_DECODE_THREADS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|count| *count > 0)
        .unwrap_or_else(|| {
            std::thread::available_parallelism().map_or(1, |count| count.get().min(4))
        })
}

#[cfg(test)]
mod tests {
    #[test]
    fn av1_hardware_registry_is_not_hidden_by_default_software_decoder() {
        ffmpeg_next::init().unwrap();
        let Some(codec) = ffmpeg_next::decoder::find_by_name("av1") else {
            return;
        };
        let choices = super::super::capabilities::codec_hardware_choices(unsafe { codec.as_ptr() });
        let candidates = super::hardware_decoder_choices(ffmpeg_next::codec::Id::AV1);
        for choice in choices {
            assert!(
                candidates
                    .iter()
                    .any(|(_, candidate)| candidate.api == choice.api)
            );
        }
    }
}
