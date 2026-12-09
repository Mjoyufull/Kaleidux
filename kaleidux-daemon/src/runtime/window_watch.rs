//! Shares one desktop window subscription among local clients.

use kaleidux_common::Response;
use std::time::Duration;
use tokio::net::UnixStream;

#[cfg(not(feature = "desktop-windows"))]
#[derive(Clone, Default)]
pub(crate) struct Client;

#[cfg(not(feature = "desktop-windows"))]
impl Client {
    pub(crate) async fn watch(
        &self,
        mut stream: UnixStream,
        timeout: Duration,
    ) -> std::io::Result<()> {
        super::ipc::write_line(
            &mut stream,
            &Response::Error("This build has no desktop window support".into()),
            timeout,
        )
        .await
    }
}

#[cfg(feature = "desktop-windows")]
pub(crate) use enabled::Client;

#[cfg(feature = "desktop-windows")]
mod enabled {
    use super::{Duration, Response, UnixStream};
    use crate::runtime::{ipc::write_line, window_sources::Source};
    use std::sync::{Arc, Weak};
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
    use tokio::sync::{Mutex, oneshot, watch};

    #[derive(Clone, Default)]
    pub(crate) struct Client {
        feed: Arc<Mutex<Weak<Feed>>>,
    }

    struct Feed {
        snapshots: watch::Receiver<Arc<serde_json::Value>>,
        _stop: oneshot::Sender<()>,
    }

    impl Client {
        async fn subscribe(&self) -> anyhow::Result<Arc<Feed>> {
            let mut current = self.feed.lock().await;
            if let Some(feed) = current
                .upgrade()
                .filter(|feed| feed.snapshots.has_changed().is_ok())
            {
                return Ok(feed);
            }
            let source = Source::detect()?;
            let (events, snapshot) = tokio::time::timeout(Duration::from_secs(3), async {
                let events = source.subscribe().await?;
                let snapshot = source.snapshot().await?;
                Ok::<_, anyhow::Error>((events, snapshot))
            })
            .await??;
            let (stop, stopped) = oneshot::channel();
            let (updates, snapshots) = watch::channel(Arc::new(snapshot));
            tokio::spawn(async move {
                tokio::select! {
                    _ = stopped => {},
                    result = update(source, events, updates) => {
                        if let Err(error) = result {
                            tracing::debug!("[DESKTOP-WINDOWS] Subscription ended: {error:#}");
                        }
                    },
                }
            });
            let feed = Arc::new(Feed {
                snapshots,
                _stop: stop,
            });
            *current = Arc::downgrade(&feed);
            Ok(feed)
        }

        pub(crate) async fn watch(
            &self,
            mut stream: UnixStream,
            timeout: Duration,
        ) -> std::io::Result<()> {
            let feed = match self.subscribe().await {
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
            let mut snapshots = feed.snapshots.clone();
            let mut disconnected = [0];
            write_line(&mut stream, &Response::Ok, timeout).await?;
            loop {
                let snapshot = snapshots.borrow_and_update().clone();
                write_line(&mut stream, snapshot.as_ref(), timeout).await?;
                tokio::select! {
                    _ = stream.read(&mut disconnected) => return Ok(()),
                    update = snapshots.changed() => if update.is_err() {
                        return Ok(());
                    },
                }
            }
        }
    }

    async fn update(
        source: Source,
        mut events: BufReader<UnixStream>,
        updates: watch::Sender<Arc<serde_json::Value>>,
    ) -> anyhow::Result<()> {
        loop {
            if !source.event(&mut events).await? {
                continue;
            }
            // Compositors send several events for a single window change.
            tokio::time::sleep(Duration::from_millis(60)).await;
            for _ in 0..32 {
                if tokio::time::timeout(Duration::ZERO, events.fill_buf())
                    .await
                    .is_err()
                {
                    break;
                }
                source.event(&mut events).await?;
            }
            let snapshot = source.snapshot().await?;
            if updates.borrow().as_ref() != &snapshot {
                updates.send_replace(Arc::new(snapshot));
            }
        }
    }
}
