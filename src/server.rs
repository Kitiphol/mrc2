//! The accept loop and per-connection loop shared by storage nodes, routers
//! and the coordinator. Each connection is one task. Requests on a
//! connection are answered in order; replies are buffered and written when
//! no complete request is left to read (so pipelined clients get batches).

use crate::resp::{self, Frame};
use bytes::{Buf, Bytes, BytesMut};
use std::future::Future;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

pub trait Handler: Send + Sync + 'static {
    /// Per-connection state (a router keeps its node connections here).
    type Session: Send + 'static;
    fn session(&self) -> Self::Session;
    /// Answer one request. `args` is never empty.
    fn handle(
        &self,
        session: &mut Self::Session,
        args: Vec<Bytes>,
    ) -> impl Future<Output = Frame> + Send;
}

pub async fn serve<H: Handler>(listener: TcpListener, handler: Arc<H>) {
    loop {
        match listener.accept().await {
            Ok((stream, _)) => {
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    if let Err(e) = connection(stream, h).await {
                        tracing::debug!("connection ended: {e}");
                    }
                });
            }
            Err(e) => {
                // Out of file descriptors and the like: wait and carry on.
                tracing::warn!("accept failed: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

async fn connection<H: Handler>(mut stream: TcpStream, h: Arc<H>) -> std::io::Result<()> {
    stream.set_nodelay(true)?;
    let mut session = h.session();
    let mut buf = BytesMut::with_capacity(4096);
    let mut out = BytesMut::new();
    loop {
        loop {
            match resp::parse_request(&buf) {
                Ok(Some((frame, n))) => {
                    buf.advance(n);
                    let Some(args) = request_args(frame) else {
                        resp::encode(
                            &Frame::error("ERR Protocol error: expected an array of bulk strings"),
                            &mut out,
                        );
                        stream.write_all(&out).await?;
                        return Ok(());
                    };
                    if args.is_empty() {
                        continue;
                    }
                    if args[0].eq_ignore_ascii_case(b"QUIT") {
                        resp::encode(&Frame::ok(), &mut out);
                        stream.write_all(&out).await?;
                        return Ok(());
                    }
                    let reply = h.handle(&mut session, args).await;
                    resp::encode(&reply, &mut out);
                }
                Ok(None) => break,
                Err(e) => {
                    resp::encode(&Frame::error(format!("ERR Protocol error: {e}")), &mut out);
                    stream.write_all(&out).await?;
                    return Ok(());
                }
            }
        }
        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }
        if stream.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}

fn request_args(frame: Frame) -> Option<Vec<Bytes>> {
    match frame {
        Frame::Array(items) => items
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => Some(b),
                _ => None,
            })
            .collect(),
        _ => None,
    }
}

/// Bind `addr`, or exit with a clear message.
pub async fn bind(addr: &str) -> TcpListener {
    match TcpListener::bind(addr).await {
        Ok(l) => l,
        Err(e) => {
            eprintln!("cannot listen on {addr}: {e}");
            std::process::exit(1);
        }
    }
}

/// Logging to stderr, `RUST_LOG` to change the level (default `info`).
pub fn init_logging() {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    let _ = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .try_init();
}
