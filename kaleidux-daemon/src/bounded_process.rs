//! Runs one bounded subprocess and reaps its entire process group.

use anyhow::Result;
use std::{
    io::Read,
    os::{fd::AsRawFd, unix::process::CommandExt},
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct ProcessChild(Child);

impl Drop for ProcessChild {
    fn drop(&mut self) {
        // SAFETY: the child owns a process group created by process_group(0).
        unsafe {
            libc::kill(-(self.0.id() as i32), libc::SIGKILL);
        }
        let _ = self.0.wait();
    }
}

pub(crate) fn capture(
    command: &mut Command,
    should_abort: impl Fn() -> bool,
    limit: Duration,
) -> Result<Vec<u8>> {
    let mut child = ProcessChild(
        command
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .process_group(0)
            .spawn()?,
    );
    let mut stdout = child.0.stdout.take().expect("piped stdout");
    // SAFETY: stdout owns this valid descriptor. Nonblocking reads allow cancellation.
    unsafe {
        let flags = libc::fcntl(stdout.as_raw_fd(), libc::F_GETFL);
        anyhow::ensure!(
            flags >= 0
                && libc::fcntl(stdout.as_raw_fd(), libc::F_SETFL, flags | libc::O_NONBLOCK) >= 0,
            "Could not configure subprocess output"
        );
    }
    let started = Instant::now();
    let mut bytes = Vec::new();
    let mut buffer = [0; 4096];
    loop {
        anyhow::ensure!(
            !should_abort() && started.elapsed() < limit,
            "Subprocess cancelled or timed out"
        );
        loop {
            match stdout.read(&mut buffer) {
                Ok(0) => break,
                Ok(count) => {
                    bytes.extend_from_slice(&buffer[..count]);
                    anyhow::ensure!(bytes.len() <= 64 * 1024, "Subprocess output exceeds 64 KiB");
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) if error.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        if let Some(status) = child.0.try_wait()? {
            anyhow::ensure!(status.success(), "Subprocess exited with {status}");
            // The final write can race the read above. Drain the pipe after exit.
            while let Ok(count) = stdout.read(&mut buffer) {
                if count == 0 {
                    break;
                }
                bytes.extend_from_slice(&buffer[..count]);
                anyhow::ensure!(bytes.len() <= 64 * 1024, "Subprocess output exceeds 64 KiB");
            }
            return Ok(bytes);
        }
        std::thread::sleep(Duration::from_millis(20));
    }
}
