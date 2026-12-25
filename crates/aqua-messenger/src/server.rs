//! Serve an [`Engine`] on a unix socket (mode 600): one JSON request line per
//! connection, one JSON response line back. Used by the host daemon and by
//! embedded agents so their stdio MCP servers (`aqua-messenger-mcp`,
//! `aqua-system-bridge-mcp`) never touch Matrix or a crypto store.

use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWriteExt, BufReader, Interest};
use tokio::net::unix::OwnedWriteHalf;
use tokio::net::{UnixListener, UnixStream};

use crate::engine::{Engine, Transport};
use crate::proto::{self, Request, Response};

/// Largest request line accepted on the socket.
const MAX_REQUEST_BYTES: u64 = 256 * 1024;

/// How often a wait looks whether a caller that closed its writing side is
/// still there to read the answer.
const HALF_CLOSED_CHECK: Duration = Duration::from_millis(200);

/// Bind the socket (mode 600). Refuses when another process answers on it
/// (single owner per identity); removes a stale socket file.
pub fn bind_socket(path: &Path) -> anyhow::Result<UnixListener> {
    if path.exists() {
        if std::os::unix::net::UnixStream::connect(path).is_ok() {
            anyhow::bail!(
                "another messenger backend is already listening on {}; refusing to start a second owner of this identity",
                path.display()
            );
        }
        std::fs::remove_file(path)?;
    }
    let l = UnixListener::bind(path)?;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    Ok(l)
}

/// Accept loop; runs until the task is aborted.
pub async fn serve<T: Transport>(listener: UnixListener, engine: Arc<Engine<T>>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let engine = engine.clone();
                tokio::spawn(async move {
                    if let Err(e) = handle_conn(stream, engine).await {
                        tracing::warn!("socket connection error: {e:#}");
                    }
                });
            }
            Err(e) => {
                tracing::error!("socket accept failed: {e}");
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

async fn handle_conn<T: Transport>(
    stream: UnixStream,
    engine: Arc<Engine<T>>,
) -> anyhow::Result<()> {
    let (rd, mut wr) = stream.into_split();
    let mut reader = BufReader::new(rd.take(MAX_REQUEST_BYTES));
    let mut line = String::new();
    reader.read_line(&mut line).await?;
    let resp = match serde_json::from_str::<Request>(line.trim()) {
        // Only a wait ends with its caller. It marks what it returns as seen,
        // so a wait nobody listens to any more would swallow the next message.
        // Every other request runs to its end: a send must not stop halfway.
        // `biased`: with both ready, the caller that is gone counts.
        Ok(req @ Request::WaitForReply { .. }) => tokio::select! {
            biased;
            () = caller_gone(&mut reader, &wr) => return Ok(()),
            resp = engine.handle(req) => resp,
        },
        Ok(req) => engine.handle(req).await,
        Err(e) => Response::err(format!("bad request: {e}")),
    };
    wr.write_all(proto::encode_line(&resp).as_bytes()).await?;
    wr.flush().await?;
    Ok(())
}

/// Resolves when the caller has closed the connection for good. A caller that
/// only closed its writing side still reads, and keeps its answer.
async fn caller_gone<R: AsyncRead + Unpin>(rd: &mut R, wr: &OwnedWriteHalf) {
    // Nothing more is expected on this connection, so this rests until it
    // ends; an error (reset) is an end as well.
    let mut buf = [0u8; 256];
    while matches!(rd.read(&mut buf).await, Ok(n) if n > 0) {}
    loop {
        match wr.ready(Interest::WRITABLE).await {
            Ok(ready) if !ready.is_write_closed() => tokio::time::sleep(HALF_CLOSED_CHECK).await,
            _ => return,
        }
    }
}
