//! On-demand MPRIS access from the control socket, outside the display loop.

use kaleidux_common::{MediaPlayerRequest, Response};
use std::time::Duration;
use tokio::net::UnixStream;

#[cfg(feature = "desktop-player")]
#[path = "media_player/watch.rs"]
mod watch;

#[cfg(not(feature = "desktop-player"))]
#[derive(Clone)]
pub(crate) struct Client;

#[cfg(not(feature = "desktop-player"))]
impl Client {
    pub(crate) fn new() -> Self {
        Self
    }

    pub(crate) async fn handle(&self, _: MediaPlayerRequest) -> Response {
        Response::Error("This build has no desktop player support".into())
    }

    pub(crate) async fn watch(
        &self,
        mut stream: UnixStream,
        _: Option<String>,
        timeout: Duration,
    ) -> std::io::Result<()> {
        super::ipc::write_line(
            &mut stream,
            &Response::Error("This build has no desktop player support".into()),
            timeout,
        )
        .await
    }
}

#[cfg(feature = "desktop-player")]
pub(crate) use mpris::Client;

#[cfg(feature = "desktop-player")]
mod mpris {
    use super::watch::Feed;
    use super::{Duration, MediaPlayerRequest, Response, UnixStream};
    use crate::runtime::ipc::write_line;
    use anyhow::{Context, Result};
    use gio::prelude::CancellableExt;
    use gio::{Cancellable, DBusCallFlags, DBusConnection};
    use glib::variant::{FromVariant, ObjectPath, StaticVariantType, ToVariant};
    use glib::{Variant, VariantTy};
    use kaleidux_common::{MediaPlayerAction, MediaPlayerStatus, PlaybackState, RepeatMode};
    use std::collections::HashMap;
    use std::sync::{Arc, Mutex, Weak};
    use tokio::io::AsyncReadExt;
    use tokio::sync::Semaphore;

    const NAME_PREFIX: &str = "org.mpris.MediaPlayer2.";
    const OBJECT: &str = "/org/mpris/MediaPlayer2";
    const PLAYER_INTERFACE: &str = "org.mpris.MediaPlayer2.Player";
    const PROPERTIES_INTERFACE: &str = "org.freedesktop.DBus.Properties";
    const CALL_TIMEOUT_MS: i32 = 350;
    const REQUEST_TIMEOUT: Duration = Duration::from_millis(1600);
    type Properties = HashMap<String, Variant>;

    #[derive(Clone)]
    pub(crate) struct Client {
        requests: Arc<Semaphore>,
        connection: Arc<Mutex<Option<DBusConnection>>>,
        feed: Arc<tokio::sync::Mutex<Weak<Feed>>>,
        focus: Arc<Mutex<Option<String>>>,
    }

    impl Client {
        pub(crate) fn new() -> Self {
            Self {
                requests: Arc::new(Semaphore::new(4)),
                connection: Arc::new(Mutex::new(None)),
                feed: Arc::new(tokio::sync::Mutex::new(Weak::new())),
                focus: Arc::new(Mutex::new(None)),
            }
        }

        pub(crate) async fn handle(&self, request: MediaPlayerRequest) -> Response {
            let change_focus = matches!(request.action, MediaPlayerAction::Focus { .. });
            let response = self.request(request, false).await;
            if change_focus
                && matches!(response, Response::Ok)
                && let Some(feed) = self.feed.lock().await.upgrade()
            {
                feed.refresh();
            }
            response
        }

        async fn request(&self, request: MediaPlayerRequest, wait: bool) -> Response {
            let requests = self.requests.clone();
            let permit = if wait {
                tokio::time::timeout(REQUEST_TIMEOUT, requests.acquire_owned())
                    .await
                    .ok()
                    .and_then(Result::ok)
            } else {
                requests.try_acquire_owned().ok()
            };
            let Some(permit) = permit else {
                return Response::Error("Desktop player requests are busy".into());
            };
            let cancel = Cancellable::new();
            let worker_cancel = cancel.clone();
            let connection = self.connection.clone();
            let focus = self.focus.clone();
            let worker = tokio::task::spawn_blocking(move || {
                let _permit = permit;
                let bus = session_bus(&connection, &worker_cancel)
                    .context("Cannot connect to the desktop session bus")?;
                execute(&bus, request, &worker_cancel, &focus)
            });
            match tokio::time::timeout(REQUEST_TIMEOUT, worker).await {
                Ok(Ok(Ok(response))) => response,
                Ok(Ok(Err(error))) => Response::Error(format!("{error:#}")),
                Ok(Err(_)) => Response::Error("Desktop player worker stopped".into()),
                Err(_) => {
                    cancel.cancel();
                    Response::Error("Desktop player request timed out".into())
                }
            }
        }

        async fn get_feed(&self) -> Result<Arc<Feed>> {
            let mut feed = self.feed.lock().await;
            if let Some(existing) = feed.upgrade().filter(|feed| !feed.is_closed()) {
                return Ok(existing);
            }
            let cancel = Cancellable::new();
            let worker_cancel = cancel.clone();
            let worker = tokio::task::spawn_blocking(move || Feed::open(&worker_cancel));
            let active = match tokio::time::timeout(REQUEST_TIMEOUT, worker).await {
                Ok(result) => Arc::new(result??),
                Err(error) => {
                    cancel.cancel();
                    return Err(error).context("Desktop player subscription timed out");
                }
            };
            *feed = Arc::downgrade(&active);
            Ok(active)
        }

        pub(crate) async fn watch(
            &self,
            mut stream: UnixStream,
            player: Option<String>,
            timeout: Duration,
        ) -> std::io::Result<()> {
            let feed = match self.get_feed().await {
                Ok(feed) => feed,
                Err(error) => {
                    return write_line(
                        &mut stream,
                        &Response::Error(format!("{error:#}")),
                        timeout,
                    )
                    .await;
                }
            };
            let mut events = feed.subscribe();
            let mut disconnected = [0];
            write_line(&mut stream, &Response::Ok, timeout).await?;
            loop {
                let response = self
                    .request(
                        MediaPlayerRequest {
                            player: player.clone(),
                            action: MediaPlayerAction::Status,
                        },
                        true,
                    )
                    .await;
                write_line(&mut stream, &response, timeout).await?;
                loop {
                    tokio::select! {
                        _ = stream.read(&mut disconnected) => return Ok(()),
                        update = events.changed() => {
                            if update.is_err() || feed.is_closed() {
                                return Ok(());
                            }
                            break;
                        },
                        _ = tokio::time::sleep(Duration::from_secs(30)) => {}
                    }
                    if feed.is_closed() {
                        return Ok(());
                    }
                }
                tokio::select! {
                    _ = stream.read(&mut disconnected) => return Ok(()),
                    _ = tokio::time::sleep(Duration::from_millis(50)) => {}
                }
                events.borrow_and_update();
            }
        }
    }

    fn session_bus(
        cached: &Mutex<Option<DBusConnection>>,
        cancel: &Cancellable,
    ) -> Result<DBusConnection> {
        if let Some(connection) = cached
            .lock()
            .map_err(|_| anyhow::anyhow!("Desktop player connection state is poisoned"))?
            .as_ref()
            .filter(|connection| !connection.is_closed())
        {
            return Ok(connection.clone());
        }
        let connection = super::open_session_bus(cancel)?;
        let mut cached = cached
            .lock()
            .map_err(|_| anyhow::anyhow!("Desktop player connection state is poisoned"))?;
        if cached.as_ref().is_none_or(DBusConnection::is_closed) {
            *cached = Some(connection);
        }
        Ok(cached
            .as_ref()
            .context("Desktop player connection is missing")?
            .clone())
    }

    fn read_properties(
        connection: &DBusConnection,
        name: &str,
        cancel: &Cancellable,
    ) -> Result<(PlaybackState, Properties)> {
        let answer = connection.call_sync(
            Some(name),
            OBJECT,
            PROPERTIES_INTERFACE,
            "GetAll",
            Some(&(PLAYER_INTERFACE,).to_variant()),
            Some(VariantTy::new("(a{sv})").expect("valid properties signature")),
            DBusCallFlags::NO_AUTO_START,
            CALL_TIMEOUT_MS,
            Some(cancel),
        )?;
        let (properties,) = answer
            .get::<(Properties,)>()
            .context("Invalid desktop player properties")?;
        let playback = match read::<String>(&properties, "PlaybackStatus").as_deref() {
            Some("Playing") => PlaybackState::Playing,
            Some("Paused") => PlaybackState::Paused,
            Some("Stopped") => PlaybackState::Stopped,
            _ => anyhow::bail!("Invalid desktop player playback state"),
        };
        Ok((playback, properties))
    }

    fn execute(
        connection: &DBusConnection,
        request: MediaPlayerRequest,
        cancel: &Cancellable,
        focus: &Mutex<Option<String>>,
    ) -> Result<Response> {
        let answer = connection.call_sync(
            Some("org.freedesktop.DBus"),
            "/org/freedesktop/DBus",
            "org.freedesktop.DBus",
            "ListNames",
            None,
            Some(&<(Vec<String>,)>::static_variant_type()),
            DBusCallFlags::NONE,
            CALL_TIMEOUT_MS,
            Some(cancel),
        )?;
        let (mut names,) = answer
            .get::<(Vec<String>,)>()
            .context("Invalid desktop session bus reply")?;
        names.retain(|name| name.starts_with(NAME_PREFIX));
        names.sort_unstable();

        if matches!(request.action, MediaPlayerAction::List) {
            return Ok(Response::MediaPlayers(names));
        }
        if let MediaPlayerAction::Focus { name } = &request.action {
            let name = name
                .as_ref()
                .map(|name| {
                    named_player(&names, name)
                        .cloned()
                        .context("No matching desktop player")
                })
                .transpose()?;
            *focus
                .lock()
                .map_err(|_| anyhow::anyhow!("Desktop player focus state is poisoned"))? = name;
            return Ok(Response::Ok);
        }
        let mut selected = None;
        if let Some(player) = request.player {
            if let Some(name) = named_player(&names, &player) {
                let (state, properties) = read_properties(connection, name, cancel)?;
                selected = Some((name, state, properties));
            }
        } else {
            let preferred = focus
                .lock()
                .map_err(|_| anyhow::anyhow!("Desktop player focus state is poisoned"))?
                .clone();
            if let Some(name) = names.iter().find(|name| Some(*name) == preferred.as_ref())
                && let Ok((state, properties)) = read_properties(connection, name, cancel)
            {
                selected = Some((name, state, properties));
            } else {
                let mut last_error = None;
                for name in &names {
                    let (state, properties) = match read_properties(connection, name, cancel) {
                        Ok(player) => player,
                        Err(error) => {
                            last_error = Some(error);
                            if cancel.is_cancelled() {
                                break;
                            }
                            continue;
                        }
                    };
                    if selected
                        .as_ref()
                        .is_none_or(|(_, previous, _)| state > *previous)
                    {
                        selected = Some((name, state, properties));
                    }
                    if state == PlaybackState::Playing {
                        break;
                    }
                }
                if selected.is_none()
                    && let Some(error) = last_error
                {
                    return Err(error.context("Cannot inspect desktop players"));
                }
            }
        }

        let action = match request.action {
            MediaPlayerAction::Status => {
                return Ok(Response::MediaPlayer(selected.map(
                    |(name, state, properties)| status(name, state, &properties),
                )));
            }
            action => action,
        };
        let (name, state, properties) = selected.context("No matching desktop player")?;
        let current = status(name, state, &properties);
        let setting = match action {
            MediaPlayerAction::Shuffle { enabled } => {
                anyhow::ensure!(
                    current.shuffle.is_some(),
                    "Desktop player does not expose shuffle"
                );
                Some(("Shuffle", enabled.to_variant()))
            }
            MediaPlayerAction::Repeat { mode } => {
                anyhow::ensure!(
                    current.repeat.is_some(),
                    "Desktop player does not expose repeat"
                );
                let mode = match mode {
                    RepeatMode::Off => "None",
                    RepeatMode::Track => "Track",
                    RepeatMode::Playlist => "Playlist",
                };
                Some(("LoopStatus", mode.to_variant()))
            }
            _ => None,
        };
        if let Some((property, value)) = setting {
            connection
                .call_sync(
                    Some(name),
                    OBJECT,
                    PROPERTIES_INTERFACE,
                    "Set",
                    Some(&(PLAYER_INTERFACE, property, value).to_variant()),
                    Some(VariantTy::UNIT),
                    DBusCallFlags::NO_AUTO_START,
                    CALL_TIMEOUT_MS,
                    Some(cancel),
                )
                .context("Desktop player rejected the setting")?;
            return Ok(Response::Ok);
        }
        let (method, parameters) = match action {
            MediaPlayerAction::Play => ("Play", None),
            MediaPlayerAction::Pause => ("Pause", None),
            MediaPlayerAction::PlayPause => ("PlayPause", None),
            MediaPlayerAction::Stop => ("Stop", None),
            MediaPlayerAction::Next => ("Next", None),
            MediaPlayerAction::Previous => ("Previous", None),
            MediaPlayerAction::Seek { offset_us } => ("Seek", Some((offset_us,).to_variant())),
            MediaPlayerAction::SeekTo {
                position_us,
                track_id,
            } => {
                anyhow::ensure!(current.can_seek, "Desktop player cannot seek");
                let live_id = current
                    .track_id
                    .as_deref()
                    .context("Desktop player did not report a track ID")?;
                anyhow::ensure!(
                    track_id.as_deref().is_none_or(|id| id == live_id),
                    "Desktop player track changed"
                );
                let track = ObjectPath::try_from(live_id)?;
                let position_us = position_us.clamp(0, current.duration_us.unwrap_or(i64::MAX));
                ("SetPosition", Some((track, position_us).to_variant()))
            }
            MediaPlayerAction::Status
            | MediaPlayerAction::List
            | MediaPlayerAction::Focus { .. }
            | MediaPlayerAction::Shuffle { .. }
            | MediaPlayerAction::Repeat { .. } => {
                unreachable!("status and settings handled above")
            }
        };
        connection
            .call_sync(
                Some(name),
                OBJECT,
                PLAYER_INTERFACE,
                method,
                parameters.as_ref(),
                Some(VariantTy::UNIT),
                DBusCallFlags::NO_AUTO_START,
                CALL_TIMEOUT_MS,
                Some(cancel),
            )
            .context("Desktop player rejected the command")?;
        Ok(Response::Ok)
    }

    fn named_player<'a>(names: &'a [String], player: &str) -> Option<&'a String> {
        if player.starts_with(NAME_PREFIX) {
            return names.iter().find(|name| *name == player);
        }
        let exact = format!("{NAME_PREFIX}{player}");
        let instance = format!("{exact}.");
        names
            .iter()
            .find(|name| **name == exact)
            .or_else(|| names.iter().find(|name| name.starts_with(&instance)))
    }

    fn status(name: &str, state: PlaybackState, properties: &Properties) -> MediaPlayerStatus {
        let metadata = read::<Properties>(properties, "Metadata").unwrap_or_default();
        let artwork_url = read::<String>(&metadata, "mpris:artUrl").filter(|url| url.len() <= 8192);
        let artwork_path = artwork_url
            .as_deref()
            .and_then(|url| glib::filename_from_uri(url).ok())
            .filter(|(path, host)| {
                path.is_absolute() && host.as_ref().is_none_or(|host| host == "localhost")
            })
            .and_then(|(path, _)| path.into_os_string().into_string().ok());
        let can_control = read::<bool>(properties, "CanControl").unwrap_or(false);
        let supports = |key| can_control && read::<bool>(properties, key).unwrap_or(false);
        MediaPlayerStatus {
            shuffle: can_control
                .then(|| read::<bool>(properties, "Shuffle"))
                .flatten(),
            repeat: if can_control {
                match read::<String>(properties, "LoopStatus").as_deref() {
                    Some("None") => Some(RepeatMode::Off),
                    Some("Track") => Some(RepeatMode::Track),
                    Some("Playlist") => Some(RepeatMode::Playlist),
                    _ => None,
                }
            } else {
                None
            },
            rate: read::<f64>(properties, "Rate").filter(|rate| rate.is_finite() && *rate > 0.0),
            player: name.to_owned(),
            state,
            track_id: read::<ObjectPath>(&metadata, "mpris:trackid").map(|id| bounded_text(&id)),
            title: read::<String>(&metadata, "xesam:title").map(|text| bounded_text(&text)),
            artists: read::<Vec<String>>(&metadata, "xesam:artist")
                .unwrap_or_default()
                .into_iter()
                .take(32)
                .map(|text| bounded_text(&text))
                .collect(),
            album: read::<String>(&metadata, "xesam:album").map(|text| bounded_text(&text)),
            position_us: read::<i64>(properties, "Position").filter(|value| *value >= 0),
            duration_us: read::<i64>(&metadata, "mpris:length").filter(|value| *value >= 0),
            artwork_url,
            artwork_path,
            can_play: supports("CanPlay"),
            can_pause: supports("CanPause"),
            can_next: supports("CanGoNext"),
            can_previous: supports("CanGoPrevious"),
            can_seek: supports("CanSeek"),
        }
    }

    fn read<T: FromVariant>(properties: &Properties, key: &str) -> Option<T> {
        properties.get(key)?.get()
    }

    fn bounded_text(text: &str) -> String {
        text.chars().take(1024).collect()
    }
}

#[cfg(feature = "desktop-player")]
fn open_session_bus(cancel: &gio::Cancellable) -> Result<gio::DBusConnection, glib::Error> {
    let address = gio::dbus_address_get_for_bus_sync(gio::BusType::Session, Some(cancel))?;
    gio::DBusConnection::for_address_sync(
        &address,
        gio::DBusConnectionFlags::AUTHENTICATION_CLIENT
            | gio::DBusConnectionFlags::MESSAGE_BUS_CONNECTION,
        None,
        Some(cancel),
    )
}
