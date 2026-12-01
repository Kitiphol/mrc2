//! A small asynchronous RESP2 client: one request, then its reply.
//!
//! Routers use it to forward commands to storage nodes, nodes use it to push
//! keys to each other, and `cluster-ctl` uses it to talk to the coordinator.

use crate::resp::{self, Frame};
use bytes::{Buf, BytesMut};
use std::io;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct Client {
    stream: TcpStream,
    buf: BytesMut,
}

impl Client {
    pub async fn connect(addr: &str) -> io::Result<Client> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Client {
            stream,
            buf: BytesMut::with_capacity(4096),
        })
    }

    /// Send one command and wait for its reply. An error *reply* (`-ERR ...`)
    /// is `Ok(Frame::Error)`. `Err` means the connection broke, and then the
    /// command may or may not have run.
    pub async fn call<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Frame> {
        let mut out = BytesMut::new();
        resp::encode_command(args, &mut out);
        self.stream.write_all(&out).await?;
        self.read_reply().await
    }

    async fn read_reply(&mut self) -> io::Result<Frame> {
        loop {
            match resp::parse_frame(&self.buf) {
                Ok(Some((frame, n))) => {
                    self.buf.advance(n);
                    return Ok(frame);
                }
                Ok(None) => {}
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e)),
            }
            if self.stream.read_buf(&mut self.buf).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed",
                ));
            }
        }
    }
}

/// Connect, send one command, return its reply.
pub async fn call_once<A: AsRef<[u8]>>(addr: &str, args: &[A]) -> io::Result<Frame> {
    Client::connect(addr).await?.call(args).await
}
