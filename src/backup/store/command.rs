//! Cloud CLIs run on the blocking pool. Spool their output to anonymous
//! files so neither a full pipe nor a large response can bypass the deadline.
use std::fs::File;
use std::io::{Read, Seek};
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use crate::error::{AppError, Result};

pub(super) struct Output {
    pub(super) status: ExitStatus,
    pub(super) stdout: File,
    pub(super) stderr: String,
}

pub(super) fn run(cmd: &mut Command, timeout: Duration) -> Result<Output> {
    let mut stdout = tempfile::tempfile()?;
    let mut stderr = tempfile::tempfile()?;
    cmd.stdin(Stdio::null())
        .stdout(stdout.try_clone()?)
        .stderr(stderr.try_clone()?);
    #[cfg(unix)]
    {
        use std::os::unix::process::CommandExt;
        cmd.process_group(0);
    }
    let program = cmd.get_program().to_string_lossy().into_owned();
    let mut child = cmd
        .spawn()
        .map_err(|e| AppError::Internal(format!("could not start {program}: {e}")))?;
    let started = Instant::now();
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break status,
            Ok(None) => {}
            Err(err) => {
                terminate(&mut child)?;
                return Err(err.into());
            }
        }
        let remaining = timeout.saturating_sub(started.elapsed());
        if remaining.is_zero() {
            terminate(&mut child)?;
            return Err(AppError::Internal(format!(
                "{program} timed out after {timeout:?}"
            )));
        }
        std::thread::sleep(remaining.min(Duration::from_millis(10)));
    };
    stdout.rewind()?;
    stderr.rewind()?;
    let mut diagnostic = Vec::new();
    stderr.take(64 * 1024).read_to_end(&mut diagnostic)?;
    Ok(Output {
        status,
        stdout,
        stderr: String::from_utf8_lossy(&diagnostic).trim().to_owned(),
    })
}

fn terminate(child: &mut Child) -> Result<()> {
    // Launchers such as gcloud can spawn a second process to do the transfer.
    #[cfg(unix)]
    {
        use rustix::process::{kill_process_group, Pid, Signal};
        let _ = kill_process_group(Pid::from_child(child), Signal::KILL);
    }
    let _ = child.kill();
    child.wait()?;
    Ok(())
}

impl Output {
    pub(super) fn checked(self, operation: &str) -> Result<File> {
        if self.status.success() {
            Ok(self.stdout)
        } else {
            Err(AppError::Internal(format!(
                "{operation} failed ({}): {}",
                self.status, self.stderr
            )))
        }
    }

    pub(super) fn created(self, operation: &str, key: &str) -> Result<()> {
        if !self.status.success()
            && (self.stderr.contains("PreconditionFailed") || self.stderr.contains("412"))
        {
            return Err(AppError::Conflict(format!("object '{key}' already exists")));
        }
        self.checked(operation).map(drop)
    }

    pub(super) fn missing(&self) -> bool {
        !self.status.success()
            && [
                "matched no objects",
                "NoSuchKey",
                "NotFound",
                "(404)",
                "HTTPError 404",
                "HTTP 404",
                "404 Not Found",
                "not found: 404",
            ]
            .iter()
            .any(|s| self.stderr.contains(s))
    }

    pub(super) fn object(self, operation: &str, key: &str) -> Result<File> {
        if self.missing() {
            return Err(AppError::NotFound(format!("object '{key}' not found")));
        }
        self.checked(operation)
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn timeout_terminates_the_launcher_and_its_worker() {
        let dir = tempfile::tempdir().unwrap();
        let marker = dir.path().join("finished");
        let mut cmd = Command::new("sh");
        cmd.arg("-c")
            .arg(r#"(sleep 0.4 && touch "$1") & wait"#)
            .arg("sh")
            .arg(&marker);
        let result = run(&mut cmd, Duration::from_millis(100));
        assert!(matches!(result, Err(AppError::Internal(msg)) if msg.contains("timed out")));
        std::thread::sleep(Duration::from_millis(450));
        assert!(!marker.exists());
    }

    #[test]
    fn large_stderr_cannot_block_stdout_or_grow_the_error_message() -> Result<()> {
        let output = run(
            Command::new("sh")
                .arg("-c")
                .arg("head -c 200000 /dev/zero >&2; printf ok"),
            Duration::from_secs(5),
        )?;
        assert!(output.status.success());
        assert_eq!(output.stderr.len(), 64 * 1024);
        assert_eq!(std::io::read_to_string(output.stdout)?, "ok");
        Ok(())
    }
}
