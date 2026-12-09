//! Shares MPRIS signal subscriptions while at least one client is watching.

use anyhow::{Context, Result};
use gio::{Cancellable, DBusCallFlags, DBusConnection, DBusMessageType, FilterId};
use glib::variant::ToVariant;
use tokio::sync::watch;

const MATCHES: [&str; 3] = [
    "type='signal',sender='org.freedesktop.DBus',interface='org.freedesktop.DBus',member='NameOwnerChanged',path='/org/freedesktop/DBus',arg0namespace='org.mpris.MediaPlayer2'",
    "type='signal',interface='org.freedesktop.DBus.Properties',member='PropertiesChanged',path='/org/mpris/MediaPlayer2',arg0='org.mpris.MediaPlayer2.Player'",
    "type='signal',interface='org.mpris.MediaPlayer2.Player',member='Seeked',path='/org/mpris/MediaPlayer2'",
];

pub(super) struct Feed {
    bus: DBusConnection,
    filter: Option<FilterId>,
    events: watch::Sender<()>,
}

impl Feed {
    pub(super) fn open(cancel: &Cancellable) -> Result<Self> {
        let bus =
            super::open_session_bus(cancel).context("Cannot connect to the desktop session bus")?;
        let (events, _) = watch::channel(());
        let signal = events.clone();
        let filter = bus.add_filter(move |_, message, incoming| {
            if incoming
                && message.message_type() == DBusMessageType::Signal
                && signal.receiver_count() != 0
                && matches!(
                    message.member().as_deref(),
                    Some("PropertiesChanged" | "Seeked" | "NameOwnerChanged")
                )
            {
                let _ = signal.send(());
            }
            Some(message.clone())
        });
        let feed = Self {
            bus,
            filter: Some(filter),
            events,
        };
        for rule in MATCHES {
            feed.bus
                .call_sync(
                    Some("org.freedesktop.DBus"),
                    "/org/freedesktop/DBus",
                    "org.freedesktop.DBus",
                    "AddMatch",
                    Some(&(rule,).to_variant()),
                    None,
                    DBusCallFlags::NONE,
                    350,
                    Some(cancel),
                )
                .context("Cannot subscribe to MPRIS signals")?;
        }
        Ok(feed)
    }

    pub(super) fn subscribe(&self) -> watch::Receiver<()> {
        self.events.subscribe()
    }

    pub(super) fn refresh(&self) {
        self.events.send_replace(());
    }

    pub(super) fn is_closed(&self) -> bool {
        self.bus.is_closed()
    }
}

impl Drop for Feed {
    fn drop(&mut self) {
        if let Some(filter) = self.filter.take() {
            self.bus.remove_filter(filter);
        }
    }
}
