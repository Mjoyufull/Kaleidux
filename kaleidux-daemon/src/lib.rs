#![allow(
    clippy::collapsible_if,
    clippy::items_after_test_module,
    clippy::too_many_arguments,
    clippy::type_complexity
)]

pub mod background;
mod bounded_process;
pub mod cache;
pub mod content;
pub mod cuda_interop;
pub(crate) mod hyprland_power;
pub mod image;
pub mod main_loop;
pub mod media_policy;
pub mod media_source;
pub mod metrics;
pub mod monitor;
pub mod monitor_manager;
pub mod observability;
pub mod orchestration;
pub mod queue;
pub mod renderer;
pub(crate) mod renderer_retry;
pub mod runtime;
pub mod scene;
mod scripting;
pub mod shaders;
pub mod video;
pub mod wayland;
pub mod wayland_loop;
#[cfg(feature = "display-x11")]
pub mod x11;
#[cfg(feature = "display-x11")]
pub mod x11_loop;
#[cfg(feature = "display-x11")]
pub mod x11_present;
