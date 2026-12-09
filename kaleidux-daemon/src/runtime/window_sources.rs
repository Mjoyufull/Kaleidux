//! Read-only window state from Hyprland and Sway's local sockets.

use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::UnixStream;

const SNAPSHOT_LIMIT: usize = 4 * 1024 * 1024;
const EVENT_LIMIT: usize = 128 * 1024;
const IPC_TIMEOUT: Duration = Duration::from_secs(2);
const SWAY_MAGIC: [u8; 6] = *b"i3-ipc";
const SWAY_SUBSCRIBE: u32 = 2;
const SWAY_GET_TREE: u32 = 4;

pub(super) enum Source {
    Hyprland { command: PathBuf, events: PathBuf },
    Sway(PathBuf),
}

impl Source {
    pub(super) fn detect() -> Result<Self> {
        if let (Some(runtime), Some(instance)) = (
            std::env::var_os("XDG_RUNTIME_DIR"),
            std::env::var_os("HYPRLAND_INSTANCE_SIGNATURE"),
        ) && Path::new(&instance).file_name() == Some(instance.as_os_str())
        {
            let directory = PathBuf::from(runtime).join("hypr").join(instance);
            let directory = directory.canonicalize().unwrap_or(directory);
            let command = directory.join(".socket.sock");
            let events = directory.join(".socket2.sock");
            if command.exists() && events.exists() {
                return Ok(Self::Hyprland { command, events });
            }
        }
        if let Some(socket) = std::env::var_os("SWAYSOCK") {
            return Ok(Self::Sway(socket.into()));
        }
        anyhow::bail!("Window watching requires a Hyprland or Sway session socket");
    }

    pub(super) async fn subscribe(&self) -> Result<BufReader<UnixStream>> {
        match self {
            Self::Hyprland { events, .. } => Ok(BufReader::new(UnixStream::connect(events).await?)),
            Self::Sway(path) => {
                let mut stream = UnixStream::connect(path).await?;
                let reply = sway_request(
                    &mut stream,
                    SWAY_SUBSCRIBE,
                    br#"["window","workspace","output","shutdown"]"#,
                )
                .await?;
                ensure!(
                    reply["success"] == true,
                    "Sway rejected the window subscription"
                );
                Ok(BufReader::new(stream))
            }
        }
    }

    pub(super) async fn event(&self, reader: &mut BufReader<UnixStream>) -> Result<bool> {
        match self {
            Self::Hyprland { .. } => {
                let mut line = Vec::new();
                let size = reader
                    .take(EVENT_LIMIT as u64 + 1)
                    .read_until(b'\n', &mut line)
                    .await?;
                ensure!(
                    size > 0 && size <= EVENT_LIMIT && line.ends_with(b"\n"),
                    "Hyprland event stream ended or exceeded its size limit"
                );
                let event = line.split(|byte| *byte == b'>').next().unwrap_or_default();
                Ok(matches!(
                    event,
                    b"openwindow"
                        | b"closewindow"
                        | b"movewindowv2"
                        | b"activewindowv2"
                        | b"windowtitlev2"
                        | b"fullscreen"
                        | b"changefloatingmode"
                        | b"workspacev2"
                        | b"focusedmonv2"
                        | b"monitoraddedv2"
                        | b"monitorremovedv2"
                        | b"configreloaded"
                        | b"activespecialv2"
                ))
            }
            Self::Sway(_) => {
                let (kind, _) = sway_reply(reader, SNAPSHOT_LIMIT).await?;
                ensure!(kind != 0x80000006, "Sway is shutting down");
                Ok(matches!(kind, 0x80000000 | 0x80000001 | 0x80000003))
            }
        }
    }

    pub(super) async fn snapshot(&self) -> Result<Value> {
        tokio::time::timeout(IPC_TIMEOUT, async {
            match self {
                Self::Hyprland { command, .. } => {
                    let (clients, monitors, focused) = tokio::try_join!(
                        hyprland_request(command, "j/clients"),
                        hyprland_request(command, "j/monitors"),
                        hyprland_request(command, "j/activewindow"),
                    )?;
                    hyprland_windows(&clients, &monitors, focused["address"].as_str())
                }
                Self::Sway(path) => {
                    let mut stream = UnixStream::connect(path).await?;
                    let tree = sway_request(&mut stream, SWAY_GET_TREE, b"").await?;
                    Ok(sway_windows(&tree))
                }
            }
        })
        .await
        .context("Desktop window snapshot timed out")?
    }
}

async fn hyprland_request(path: &Path, command: &str) -> Result<Value> {
    let mut stream = UnixStream::connect(path).await?;
    stream.write_all(command.as_bytes()).await?;
    let mut data = Vec::new();
    stream
        .take(SNAPSHOT_LIMIT as u64 + 1)
        .read_to_end(&mut data)
        .await?;
    ensure!(data.len() <= SNAPSHOT_LIMIT, "Hyprland reply is too large");
    Ok(serde_json::from_slice(&data)?)
}

async fn sway_request(stream: &mut UnixStream, kind: u32, data: &[u8]) -> Result<Value> {
    let mut header = [0; 14];
    header[..6].copy_from_slice(&SWAY_MAGIC);
    header[6..10].copy_from_slice(&(data.len() as u32).to_le_bytes());
    header[10..].copy_from_slice(&kind.to_le_bytes());
    stream.write_all(&header).await?;
    stream.write_all(data).await?;
    let (reply, data) = sway_reply(stream, SNAPSHOT_LIMIT).await?;
    ensure!(reply == kind, "Unexpected Sway IPC response type");
    Ok(serde_json::from_slice(&data)?)
}

async fn sway_reply(reader: &mut (impl AsyncRead + Unpin), limit: usize) -> Result<(u32, Vec<u8>)> {
    let mut magic = [0; 6];
    reader.read_exact(&mut magic).await?;
    ensure!(magic == SWAY_MAGIC, "Invalid Sway IPC header");
    let size = reader.read_u32_le().await? as usize;
    let kind = reader.read_u32_le().await?;
    ensure!(size <= limit, "Sway IPC response is too large");
    let mut data = vec![0; size];
    reader.read_exact(&mut data).await?;
    Ok((kind, data))
}

fn hyprland_windows(clients: &Value, monitors: &Value, focused: Option<&str>) -> Result<Value> {
    let outputs: HashMap<_, _> = monitors
        .as_array()
        .context("Invalid Hyprland monitor list")?
        .iter()
        .filter_map(|monitor| Some((monitor["id"].as_i64()?, monitor["name"].as_str()?)))
        .collect();
    let windows: Vec<_> = clients
        .as_array()
        .context("Invalid Hyprland client list")?
        .iter()
        .filter(|client| client["mapped"] != false)
        .filter_map(|client| {
            let address = client["address"].as_str()?;
            let mode = client["fullscreen"].as_u64();
            let [x, y] = point(&client["at"])?;
            let [width, height] = point(&client["size"])?;
            Some(json!({
                "id": address,
                "title": client["title"].as_str(),
                "app_id": client["class"].as_str(),
                "output": client["monitor"].as_i64().and_then(|id| outputs.get(&id)),
                "geometry": [x, y, width, height],
                "focused": focused == Some(address),
                "fullscreen": mode.map(|mode| mode & 2 != 0).or(client["fullscreen"].as_bool()),
                "maximized": mode.map(|mode| mode & 1 != 0),
            }))
        })
        .collect();
    Ok(json!({"compositor": "hyprland", "windows": windows}))
}

fn point(value: &Value) -> Option<[i64; 2]> {
    Some([value[0].as_i64()?, value[1].as_i64()?])
}

fn sway_windows(tree: &Value) -> Value {
    let mut pending = vec![(tree, None)];
    let mut windows = Vec::new();
    while let Some((node, output)) = pending.pop() {
        let output = if node["type"] == "output" {
            node["name"].as_str()
        } else {
            output
        };
        if let Some(id) = node["id"].as_u64()
            && (node["app_id"].is_string()
                || node["window"].is_number()
                || node["shell"].is_string())
        {
            let rect = &node["rect"];
            windows.push(json!({
                "id": id.to_string(),
                "title": node["name"].as_str(),
                "app_id": node["app_id"].as_str().or_else(|| node["window_properties"]["class"].as_str()),
                "output": output,
                "geometry": [rect["x"].as_i64(), rect["y"].as_i64(), rect["width"].as_i64(), rect["height"].as_i64()],
                "focused": node["focused"].as_bool(),
                "fullscreen": node["fullscreen_mode"].as_u64().map(|mode| mode != 0),
                "maximized": null,
            }));
        }
        for children in [&node["floating_nodes"], &node["nodes"]] {
            if let Some(children) = children.as_array() {
                pending.extend(children.iter().rev().map(|child| (child, output)));
            }
        }
    }
    json!({"compositor": "sway", "windows": windows})
}
