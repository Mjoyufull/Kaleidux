use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Update a live HTML wallpaper, or read its applied overrides if no values are supplied.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct WebRequest {
    pub output: Option<String>,
    pub properties: Option<Map<String, Value>>,
    pub volume: Option<u8>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct WebState {
    pub output: String,
    pub properties: Map<String, Value>,
    pub volume: u8,
}
