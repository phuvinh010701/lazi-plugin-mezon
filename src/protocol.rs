//! The parts of the Lazi plugin protocol (version 1) this plugin uses. Unknown fields are ignored.

use std::collections::HashMap;
use std::sync::{Mutex, MutexGuard};

use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::sync::mpsc;

use crate::error::{Code, Locale, PluginError};

/// Longest line in either direction.
pub const MAX_LINE: usize = 8 * 1024 * 1024;

pub const PARSE_ERROR: i32 = -32700;
pub const INVALID_REQUEST: i32 = -32600;
pub const METHOD_NOT_FOUND: i32 = -32601;
pub const INVALID_PARAMS: i32 = -32602;
/// An error of the plugin itself, described by `error.data`.
const PLUGIN_ERROR: i32 = -32000;

/// The bot token. It has no `Debug`, so it cannot be printed by accident.
#[derive(Deserialize)]
#[serde(transparent)]
pub struct Secret(String);

impl Secret {
    /// The value without surrounding white space.
    pub fn expose(&self) -> &str {
        self.0.trim()
    }
}

#[derive(Deserialize)]
pub struct InitializeParams {
    #[serde(default)]
    pub locale: String,
}

#[derive(Deserialize)]
pub struct Account {
    #[serde(default)]
    pub values: HashMap<String, String>,
    pub secret: Secret,
}

#[derive(Deserialize)]
pub struct CheckParams {
    pub account: Account,
}

#[derive(Deserialize)]
pub struct ConnectParams {
    pub account: Account,
    #[serde(default)]
    pub targets: Vec<Target>,
}

/// `{ "dm": chatId }` or `{ "id": … }`.
#[derive(Deserialize)]
pub struct Target {
    pub dm: Option<String>,
    pub id: Option<String>,
}

#[derive(Deserialize)]
pub struct TargetsParams {
    pub group: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SendParams {
    pub target: Target,
    pub reply_ref: Option<String>,
    pub text: String,
    /// Unicode characters at the start of `text` that are bold.
    #[serde(default)]
    pub bold_end: usize,
}

pub fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// Reads one line into `buf`, without its line break. `false` at the end of the input.
pub async fn read_line<R: AsyncBufRead + Unpin>(
    input: &mut R,
    buf: &mut Vec<u8>,
) -> std::io::Result<bool> {
    buf.clear();
    let limit = MAX_LINE as u64 + 1;
    let read = input.take(limit).read_until(b'\n', buf).await?;
    if read == 0 {
        return Ok(false);
    }
    if buf.last() == Some(&b'\n') {
        buf.pop();
    } else if buf.len() > MAX_LINE {
        return Err(std::io::ErrorKind::InvalidData.into());
    }
    Ok(true)
}

/// The messages to Lazi, in order.
#[derive(Clone)]
pub struct Out(mpsc::Sender<String>);

impl Out {
    /// Also returns the queue for [`write_lines`].
    pub fn new() -> (Self, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(64);
        (Out(tx), rx)
    }

    /// `false` when the line is too long to send.
    async fn send(&self, message: &Value) -> bool {
        let mut line = message.to_string();
        if line.len() > MAX_LINE {
            return false;
        }
        line.push('\n');
        // The queue closes only when the process is about to stop.
        let _ = self.0.send(line).await;
        true
    }

    pub async fn result(&self, id: Value, result: Value, locale: Locale) {
        let message = json!({ "jsonrpc": "2.0", "id": id, "result": result });
        if !self.send(&message).await {
            let error = PluginError::permanent(Code::BadResponse);
            self.plugin_error(id, &error, locale).await;
        }
    }

    pub async fn plugin_error(&self, id: Value, error: &PluginError, locale: Locale) {
        let error = json!({
            "code": PLUGIN_ERROR,
            "message": error.code.as_str(),
            "data": error.data(locale),
        });
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "error": error }))
            .await;
    }

    pub async fn rpc_error(&self, id: Value, code: i32) {
        let message = match code {
            PARSE_ERROR => "Parse error",
            INVALID_REQUEST => "Invalid request",
            METHOD_NOT_FOUND => "Method not found",
            _ => "Invalid params",
        };
        let error = json!({ "code": code, "message": message });
        self.send(&json!({ "jsonrpc": "2.0", "id": id, "error": error }))
            .await;
    }

    /// A notification that would be too long is dropped.
    pub async fn notify(&self, method: &str, params: Value) {
        self.send(&json!({ "jsonrpc": "2.0", "method": method, "params": params }))
            .await;
    }
}

/// Writes queued lines until the output fails.
pub async fn write_lines<W: AsyncWrite + Unpin>(mut output: W, mut lines: mpsc::Receiver<String>) {
    while let Some(line) = lines.recv().await {
        if output.write_all(line.as_bytes()).await.is_err() || output.flush().await.is_err() {
            return;
        }
    }
}
