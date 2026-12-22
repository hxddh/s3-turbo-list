//! External `credential_process` provider (`~/.aws/config`).
//!
//! Spawns the configured command with a bounded timeout and bounded stdout/stderr
//! capture, parses the AWS `Version: 1` JSON payload, and redacts any error
//! output so secrets never leak into logs or JSON results.

use super::{Credentials, CredentialsProvider, CredsError, CredsFuture};
use serde::Deserialize;
use std::io::Read;
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

const DEFAULT_PROCESS_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_PROCESS_STDOUT_BYTES: usize = 1024 * 1024;
const MAX_PROCESS_STDERR_BYTES: usize = 4096;

#[derive(Debug, Clone)]
pub struct CredentialProcessProvider {
    command: String,
    timeout: Duration,
}

impl CredentialProcessProvider {
    pub fn new(command: String) -> Self {
        Self::with_timeout(command, DEFAULT_PROCESS_TIMEOUT)
    }

    pub fn with_timeout(command: String, timeout: Duration) -> Self {
        Self { command, timeout }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ProcessCredentialsJson {
    version: u32,
    access_key_id: String,
    secret_access_key: String,
    #[serde(default)]
    session_token: Option<String>,
    #[serde(default)]
    expiration: Option<String>,
}

impl CredentialsProvider for CredentialProcessProvider {
    fn provide_credentials(&self) -> CredsFuture<'_> {
        let command = self.command.clone();
        let timeout = self.timeout;
        Box::pin(async move {
            tokio::task::spawn_blocking(move || run_credential_process(&command, timeout))
                .await
                .map_err(|e| CredsError::Provider(format!("credential_process task failed: {e}")))?
        })
    }
}

fn run_credential_process(command: &str, timeout: Duration) -> Result<Credentials, CredsError> {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return Err(CredsError::Provider(
            "credential_process command is empty".to_string(),
        ));
    }

    let mut cmd = if cfg!(windows) {
        let mut c = Command::new("cmd");
        c.args(["/C", trimmed]);
        c
    } else {
        let mut c = Command::new("sh");
        c.args(["-c", trimmed]);
        c
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd
        .spawn()
        .map_err(|e| CredsError::Provider(format!("failed to spawn credential_process: {e}")))?;

    let stdout_pipe = child.stdout.take();
    let stderr_pipe = child.stderr.take();

    let stdout_handle =
        std::thread::spawn(move || read_bounded(stdout_pipe, MAX_PROCESS_STDOUT_BYTES));
    let stderr_handle =
        std::thread::spawn(move || read_and_drain_bounded(stderr_pipe, MAX_PROCESS_STDERR_BYTES));

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(st)) => break st,
            Ok(None) => {
                let now = Instant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return Err(CredsError::Transient(format!(
                        "credential_process timed out after {}s",
                        timeout.as_secs()
                    )));
                }
                std::thread::sleep(Duration::from_millis(10).min(deadline - now));
            }
            Err(e) => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(CredsError::Provider(format!(
                    "failed waiting for credential_process: {e}"
                )));
            }
        }
    };

    let stdout = stdout_handle
        .join()
        .unwrap_or_else(|_| Err("stdout reader panicked".to_string()))
        .map_err(CredsError::Provider)?;
    let stderr = stderr_handle
        .join()
        .ok()
        .and_then(Result::ok)
        .unwrap_or_default();

    if !status.success() {
        let stderr_str = String::from_utf8_lossy(&stderr);
        let snippet = sanitize_stderr_excerpt(stderr_str.trim());
        let detail = if snippet.is_empty() {
            format!("credential_process exited with {status}")
        } else {
            format!("credential_process exited with {status}: {snippet}")
        };
        return Err(CredsError::Provider(detail));
    }

    // Never include raw stdout in JSON parse errors so partial secrets cannot leak.
    let parsed: ProcessCredentialsJson = serde_json::from_slice(&stdout).map_err(|e| {
        CredsError::Provider(format!(
            "credential_process returned invalid JSON (line {}, column {})",
            e.line(),
            e.column()
        ))
    })?;
    if parsed.version != 1 {
        return Err(CredsError::Provider(format!(
            "credential_process returned unsupported Version {} (expected 1)",
            parsed.version
        )));
    }
    if parsed.access_key_id.trim().is_empty() || parsed.secret_access_key.is_empty() {
        return Err(CredsError::Provider(
            "credential_process returned empty AccessKeyId or SecretAccessKey".to_string(),
        ));
    }
    let expiry = match parsed.expiration.as_deref() {
        Some(raw) if !raw.trim().is_empty() => Some(
            crate::time_util::parse_rfc3339_system_time(raw.trim()).map_err(|_| {
                CredsError::Provider(
                    "credential_process returned invalid Expiration timestamp".to_string(),
                )
            })?,
        ),
        _ => None,
    };

    Ok(Credentials::new(
        parsed.access_key_id,
        parsed.secret_access_key,
        parsed.session_token,
        expiry,
    ))
}

fn read_bounded<R: Read>(reader: Option<R>, limit: usize) -> Result<Vec<u8>, String> {
    let Some(mut r) = reader else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = r.read(&mut buf).map_err(|e| format!("read error: {e}"))?;
        if n == 0 {
            break;
        }
        if out.len().saturating_add(n) > limit {
            return Err(format!("credential_process output exceeded {limit} bytes"));
        }
        out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
}

/// Capture up to `limit` bytes of stderr for diagnostics while draining any
/// remaining output to EOF so chatty helpers never hit `EPIPE` / `SIGPIPE`.
fn read_and_drain_bounded<R: Read>(reader: Option<R>, limit: usize) -> Result<Vec<u8>, String> {
    let Some(mut r) = reader else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        let n = r.read(&mut buf).map_err(|e| format!("read error: {e}"))?;
        if n == 0 {
            break;
        }
        if out.len() < limit {
            let take = (limit - out.len()).min(n);
            out.extend_from_slice(&buf[..take]);
        }
    }
    Ok(out)
}

/// Redact any URI-like tokens (which may contain userinfo or query tokens) and
/// bound stderr diagnostic excerpts from failed `credential_process` runs.
fn sanitize_stderr_excerpt(raw: &str) -> String {
    if raw.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    for (i, token) in raw.split_whitespace().enumerate() {
        if i > 0 {
            out.push(' ');
        }
        if token.contains("://") || token.contains('@') {
            out.push_str(&crate::redact::redact_url(token));
        } else {
            out.push_str(token);
        }
        if out.len() >= 256 {
            let mut cut = 256.min(out.len());
            while cut > 0 && !out.is_char_boundary(cut) {
                cut -= 1;
            }
            out.truncate(cut);
            out.push_str("...");
            break;
        }
    }
    out
}
