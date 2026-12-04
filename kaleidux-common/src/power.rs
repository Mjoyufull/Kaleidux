use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Copy, Default, PartialEq, Deserialize, Serialize)]
pub struct PowerStatus {
    /// None when the machine's power source is unknown.
    pub on_battery: Option<bool>,
    /// Aggregate charge of the system batteries, from 0 to 100.
    pub battery_percent: Option<f64>,
}
