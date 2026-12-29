//! Resolves hosted video URLs through an installed yt-dlp process off the display loop.
//! Output, runtime and retries are bounded; no media download or site API is implemented here.

use std::process::Command;
use std::time::Duration;

use super::PlaybackSource;
use serde::Deserialize;

pub(crate) fn resolve(
    uri: &str,
    verify_formats: bool,
    should_abort: impl Fn() -> bool,
) -> anyhow::Result<PlaybackSource> {
    if !is_youtube(uri) {
        return Ok(uri.into());
    }
    let format = std::env::var("KLD_YTDLP_FORMAT")
        .unwrap_or_else(|_| "best[height<=2160]/bestvideo[height<=2160]".to_owned());
    let mut command = Command::new("yt-dlp");
    command.args([
        "--ignore-config",
        "--no-playlist",
        "--skip-download",
        "--print",
        "%(.{url,http_headers,requested_formats})j",
        "--socket-timeout",
        "10",
        "--retries",
        "1",
        "--extractor-retries",
        "1",
        "--user-agent",
        super::DEFAULT_USER_AGENT,
        "--format",
        &format,
    ]);
    if verify_formats {
        // The first stream can be rejected after resolution. Ask yt-dlp to
        // select an available format on the existing one-shot recovery.
        command.arg("--check-formats");
    }
    if let Ok(browser) = std::env::var("KLD_YTDLP_COOKIES_FROM_BROWSER") {
        command.args(["--cookies-from-browser", &browser]);
    }
    let bytes = crate::bounded_process::capture(
        command.arg("--").arg(uri),
        should_abort,
        Duration::from_secs(30),
    )
    .map_err(|error| anyhow::anyhow!("yt-dlp could not resolve this stream: {error:#}"))?;
    parse_resolution(&bytes)
}

fn parse_resolution(bytes: &[u8]) -> anyhow::Result<PlaybackSource> {
    #[derive(Deserialize)]
    struct Resolution {
        url: Option<String>,
        http_headers: Option<std::collections::BTreeMap<String, String>>,
        requested_formats: Option<Vec<serde_json::Value>>,
    }

    let Resolution {
        url,
        http_headers,
        requested_formats,
    } = serde_json::from_slice(bytes)
        .map_err(|_| anyhow::anyhow!("yt-dlp returned invalid stream metadata"))?;
    anyhow::ensure!(
        requested_formats.is_none_or(|formats| formats.len() <= 1),
        "Choose a single combined or video-only yt-dlp format"
    );
    let uri = url.ok_or_else(|| anyhow::anyhow!("yt-dlp returned no stream URL"))?;
    anyhow::ensure!(
        (uri.starts_with("https://") || uri.starts_with("http://"))
            && matches!(
                super::MediaSource::parse(&uri),
                Ok(super::MediaSource::Network(_))
            ),
        "Resolver did not return an HTTP media URL"
    );
    let mut headers = Vec::new();
    if let Some(http_headers) = http_headers {
        // Session credentials and transport-managed fields such as Cookie,
        // Authorization, Host and Range stay with their owning HTTP client.
        for name in [
            "User-Agent",
            "Referer",
            "Origin",
            "Accept",
            "Accept-Language",
            "Sec-Fetch-Mode",
        ] {
            if let Some((_, value)) = http_headers.iter().find(|(key, value)| {
                key.eq_ignore_ascii_case(name)
                    && !value.is_empty()
                    && value.len() <= 4096
                    && value.bytes().all(|byte| (b' '..=b'~').contains(&byte))
            }) {
                headers.push((name, value.to_owned()));
            }
        }
    }
    Ok(PlaybackSource {
        uri,
        headers,
        network_recovery: false,
    })
}

fn is_youtube(uri: &str) -> bool {
    let Some((_, address)) = uri.split_once("://") else {
        return false;
    };
    let authority = address.split(['/', '?', '#']).next().unwrap_or("");
    let host_port = authority.rsplit('@').next().unwrap_or("");
    let host = host_port
        .split(':')
        .next()
        .unwrap_or("")
        .trim_end_matches('.');
    [
        "youtube.com",
        "www.youtube.com",
        "m.youtube.com",
        "youtu.be",
        "www.youtu.be",
    ]
    .iter()
    .any(|candidate| host.eq_ignore_ascii_case(candidate))
}

#[cfg(test)]
mod tests {
    #[test]
    fn resolver_headers_exclude_credentials_and_invalid_values() {
        let source = super::parse_resolution(
            br#"{
            "url":"https://example.invalid/video.mp4",
            "http_headers":{
                "user-agent":"Fixture/1.0",
                "Accept-Language":"en-US,en;q=0.5",
                "Referer":"https://example.invalid/watch",
                "Cookie":"session=secret",
                "Authorization":"Basic ZZZ",
                "Range":"bytes=0-",
                "Origin":"bad\r\nInjected: yes"
            }
        }"#,
        )
        .unwrap();
        assert_eq!(source.user_agent(), "Fixture/1.0");
        assert_eq!(
            source.extra_headers().collect::<Vec<_>>(),
            [
                ("Referer", "https://example.invalid/watch"),
                ("Accept-Language", "en-US,en;q=0.5")
            ]
        );
        assert!(super::parse_resolution(br#"{"requested_formats":[{},{}]}"#).is_err());
    }

    #[test]
    fn youtube_authorities_accept_ports_without_matching_other_hosts_or_paths() {
        for uri in [
            "https://youtube.com:443/watch?v=x",
            "https://WWW.YouTube.Com:443/watch?v=x",
            "https://youtu.be/x",
            "https://user@youtube.com.:443/watch?v=x",
        ] {
            assert!(super::is_youtube(uri), "{uri}");
        }
        for uri in [
            "https://youtube.com.attacker.invalid/watch",
            "https://youtube.com@attacker.invalid/watch",
            "https://example.com/youtube.com/watch",
            "http://[::1]:8080/video.mp4",
        ] {
            assert!(!super::is_youtube(uri), "{uri}");
        }
    }
}
