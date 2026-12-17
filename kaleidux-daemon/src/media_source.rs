//! Classifies user-selected media before filesystem admission or decoder creation.
//! Queue locators preserve remote URLs; only local sources enter filesystem probes.

use std::path::{Path, PathBuf};

/// A half-open playback interval in the source timeline, shared by all decoders.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct PlaybackWindow {
    pub start_ns: u64,
    pub end_ns: u64,
}

#[cfg(feature = "network-sources")]
pub mod network;

const DEFAULT_USER_AGENT: &str = "Mozilla/5.0";

/// A decoder locator and the public HTTP headers associated with its resolution.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct PlaybackSource {
    pub(crate) uri: String,
    pub(crate) headers: Vec<(&'static str, String)>,
    pub(crate) network_recovery: bool,
}

impl From<&str> for PlaybackSource {
    fn from(uri: &str) -> Self {
        Self {
            uri: uri.to_owned(),
            headers: Vec::new(),
            network_recovery: false,
        }
    }
}

impl PlaybackSource {
    pub(crate) fn user_agent(&self) -> &str {
        self.headers
            .iter()
            .find_map(|(name, value)| (*name == "User-Agent").then_some(value.as_str()))
            .unwrap_or(DEFAULT_USER_AGENT)
    }

    pub(crate) fn extra_headers(&self) -> impl Iterator<Item = (&'static str, &str)> {
        self.headers
            .iter()
            .filter(|(name, _)| *name != "User-Agent")
            .map(|(name, value)| (*name, value.as_str()))
    }

    #[cfg(feature = "backend-ffmpeg")]
    pub(crate) fn ffmpeg_input_options(&self) -> ffmpeg_next::Dictionary<'static> {
        let mut options = ffmpeg_next::Dictionary::new();
        if self.uri.contains("://") {
            options.set("rw_timeout", "10000000");
            options.set("user_agent", self.user_agent());
            let mut headers = String::new();
            for (name, value) in self.extra_headers() {
                use std::fmt::Write;
                let _ = write!(headers, "{name}: {value}\r\n");
            }
            if !headers.is_empty() {
                options.set("headers", &headers);
            }
        }
        options
    }
}

pub(crate) fn resolve_for_playback(
    input: &str,
    network_recovery: bool,
    should_abort: impl Fn() -> bool,
) -> anyhow::Result<PlaybackSource> {
    #[cfg(not(feature = "network-sources"))]
    let _ = (&should_abort, network_recovery);
    match MediaSource::parse(input)? {
        MediaSource::Network(uri) => {
            #[cfg(feature = "network-sources")]
            {
                let mut source = network::resolve(&uri, network_recovery, should_abort)?;
                source.network_recovery = network_recovery;
                Ok(source)
            }
            #[cfg(not(feature = "network-sources"))]
            anyhow::bail!("Network sources are disabled: {}", uri);
        }
        MediaSource::File(path) => Ok(PlaybackSource::from(path.to_string_lossy().as_ref())),
        MediaSource::Colour(_) => anyhow::bail!("A solid colour is not a video source"),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MediaSource {
    File(PathBuf),
    Network(String),
    Colour([u8; 4]),
}

impl MediaSource {
    pub fn parse(input: &str) -> anyhow::Result<Self> {
        if let Some(colour) = parse_colour(input) {
            return Ok(Self::Colour(colour));
        }
        anyhow::ensure!(
            !input.starts_with('#')
                && !input.starts_with("colour:")
                && !input.starts_with("color:"),
            "A colour must use #RRGGBB or #RRGGBBAA"
        );
        let normalized = if [
            "youtube.com/",
            "www.youtube.com/",
            "m.youtube.com/",
            "youtu.be/",
        ]
        .iter()
        .any(|prefix| input.starts_with(prefix))
        {
            format!("https://{input}")
        } else {
            input.to_owned()
        };
        if normalized.contains("://") {
            anyhow::ensure!(
                cfg!(feature = "network-sources"),
                "Network sources are disabled in this build (enable network-sources)"
            );
            let (scheme, address) = normalized.split_once("://").expect("scheme delimiter");
            anyhow::ensure!(
                matches!(scheme, "http" | "https" | "rtsp" | "rtsps"),
                "Unsupported media URL scheme"
            );
            anyhow::ensure!(
                !address.is_empty()
                    && !normalized
                        .chars()
                        .any(|ch| ch.is_control() || ch.is_whitespace()),
                "Invalid media URL"
            );
            return Ok(Self::Network(normalized));
        }
        Ok(Self::File(PathBuf::from(input)))
    }

    pub fn is_virtual(path: &Path) -> bool {
        matches!(
            Self::parse(&path.to_string_lossy()),
            Ok(Self::Network(_) | Self::Colour(_))
        )
    }

    pub fn locator(&self) -> PathBuf {
        match self {
            Self::File(path) => path.clone(),
            Self::Network(uri) => PathBuf::from(uri),
            Self::Colour(rgba) => PathBuf::from(format!(
                "colour:#{:02x}{:02x}{:02x}{:02x}",
                rgba[0], rgba[1], rgba[2], rgba[3]
            )),
        }
    }
}

pub fn parse_colour(input: &str) -> Option<[u8; 4]> {
    let value = input
        .strip_prefix("colour:")
        .or_else(|| input.strip_prefix("color:"))
        .unwrap_or(input);
    let digits = value.strip_prefix('#')?;
    if !matches!(digits.len(), 6 | 8) || !digits.is_ascii() {
        return None;
    }
    let mut result = [255; 4];
    for (index, channel) in result.iter_mut().enumerate().take(digits.len() / 2) {
        *channel = u8::from_str_radix(&digits[index * 2..index * 2 + 2], 16).ok()?;
    }
    Some(result)
}

#[cfg(test)]
mod tests {
    #[test]
    fn colours_are_validated_and_have_a_canonical_locator() {
        let source = super::MediaSource::parse("#1a1b26").unwrap();
        assert_eq!(source, super::MediaSource::Colour([26, 27, 38, 255]));
        assert_eq!(
            super::MediaSource::parse(source.locator().to_str().unwrap()).unwrap(),
            source
        );
        assert_eq!(super::parse_colour("#zz0022"), None);
    }

    #[cfg(feature = "network-sources")]
    #[test]
    fn network_sources_accept_youtube_and_reject_unsupported_protocols() {
        assert!(matches!(
            super::MediaSource::parse("youtu.be/example").unwrap(),
            super::MediaSource::Network(_)
        ));
        assert!(super::MediaSource::parse("ftp://example/video.mp4").is_err());
        assert!(super::MediaSource::parse("https://example/\nsecret").is_err());
    }
}
