use serde::{Deserialize, Serialize};

#[derive(Debug, Serialize, Deserialize)]
pub struct MediaPlayerRequest {
    pub player: Option<String>,
    #[serde(default)]
    pub action: MediaPlayerAction,
}

#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case", tag = "type")]
pub enum MediaPlayerAction {
    #[default]
    Status,
    List,
    Focus {
        name: Option<String>,
    },
    Play,
    Pause,
    PlayPause,
    Stop,
    Next,
    Previous,
    Shuffle {
        enabled: bool,
    },
    Repeat {
        mode: RepeatMode,
    },
    SeekTo {
        position_us: i64,
        track_id: Option<String>,
    },
    Seek {
        offset_us: i64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlaybackState {
    Stopped,
    Paused,
    Playing,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct MediaPlayerStatus {
    #[serde(default)]
    pub shuffle: Option<bool>,
    #[serde(default)]
    pub repeat: Option<RepeatMode>,
    #[serde(default)]
    pub rate: Option<f64>,
    pub player: String,
    pub state: PlaybackState,
    pub track_id: Option<String>,
    pub title: Option<String>,
    pub artists: Vec<String>,
    pub album: Option<String>,
    pub position_us: Option<i64>,
    pub duration_us: Option<i64>,
    pub artwork_url: Option<String>,
    pub artwork_path: Option<String>,
    pub can_play: bool,
    pub can_pause: bool,
    pub can_next: bool,
    pub can_previous: bool,
    pub can_seek: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepeatMode {
    Off,
    Track,
    Playlist,
}
