//! Async networking (Tokio). A single TCP port serves both:
//!   * client `SET`/`GET`/`DEL` requests (the zero-copy binary protocol), and
//!   * peer-to-peer Raft RPCs (`RAFT_RPC` frames carrying a JSON-encoded
//!     [`RpcMessage`] payload — see module docs on that tradeoff in `raft::rpc`).
//!
//! State mutation is never done inline on the connection task: client writes
//! go through [`raft::propose`] (which itself only briefly locks the shared
//! `RaftNode` to append + kick off replication), and inbound Raft RPCs are
//! handed to the consensus loop via an `Envelope::Request` + oneshot reply,
//! keeping the `RaftNode`'s state machine single-threaded despite many
//! concurrent connections.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{mpsc, oneshot, watch};

use crate::metrics::Metrics;
use crate::protocol::{Frame, OpCode};
use crate::raft::rpc::{NodeId, RpcMessage};
use crate::raft::{node::propose, Envelope, ProposeError, SharedNode};
use crate::storage::{Command, Storage};

/// Dial a peer, send one Raft RPC, and wait (bounded) for its single-frame
/// response. Used for both `RequestVote` and `AppendEntries` — connections
/// are short-lived (one RPC per TCP connection) which keeps peer failure
/// handling trivial (a dead peer just times out / fails to connect).
pub async fn send_rpc(addr: SocketAddr, msg: RpcMessage) -> Option<RpcMessage> {
    let fut = async move {
        let mut stream = TcpStream::connect(addr).await.ok()?;
        let payload = serde_json::to_vec(&msg).ok()?;
        let frame = Frame::new(OpCode::RaftRpc, &b""[..], payload);
        let mut buf = BytesMut::new();
        frame.encode(&mut buf);
        stream.write_all(&buf).await.ok()?;

        let mut read_buf = BytesMut::with_capacity(1024);
        loop {
            let n = stream.read_buf(&mut read_buf).await.ok()?;
            if n == 0 {
                return None;
            }
            if let Ok(Some(reply_frame)) = Frame::decode(&mut read_buf) {
                return serde_json::from_slice::<RpcMessage>(&reply_frame.val).ok();
            }
        }
    };
    tokio::time::timeout(Duration::from_millis(300), fut)
        .await
        .ok()
        .flatten()
}

pub struct ServerContext {
    pub node: SharedNode,
    pub storage: Arc<Storage>,
    pub metrics: Arc<Metrics>,
    pub applied_tx: watch::Sender<u64>,
    pub tx_inbound: mpsc::Sender<Envelope>,
    pub cluster_addrs: HashMap<NodeId, SocketAddr>,
}

pub async fn run_listener(addr: SocketAddr, ctx: Arc<ServerContext>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    loop {
        let (socket, _peer) = listener.accept().await?;
        let ctx = ctx.clone();
        tokio::spawn(async move {
            if let Err(e) = handle_connection(socket, ctx).await {
                // Connection-level errors (peer disconnect, bad frame) are
                // expected under normal churn; nothing to escalate.
                let _ = e;
            }
        });
    }
}

async fn handle_connection(mut socket: TcpStream, ctx: Arc<ServerContext>) -> std::io::Result<()> {
    let mut read_buf = BytesMut::with_capacity(4096);
    let mut applied_rx = ctx.applied_tx.subscribe();

    loop {
        let frame = loop {
            match Frame::decode(&mut read_buf) {
                Ok(Some(f)) => break Some(f),
                Ok(None) => {
                    let n = socket.read_buf(&mut read_buf).await?;
                    if n == 0 {
                        return Ok(()); // peer closed
                    }
                }
                Err(_) => return Ok(()), // malformed frame, drop connection
            }
        };
        let Some(frame) = frame else { return Ok(()) };

        let response = match frame.op_code {
            OpCode::Set => {
                let key = String::from_utf8_lossy(&frame.key).to_string();
                let val = String::from_utf8_lossy(&frame.val).to_string();
                handle_write(&ctx, &mut applied_rx, Command::Set { key, val }).await
            }
            OpCode::Del => {
                let key = String::from_utf8_lossy(&frame.key).to_string();
                handle_write(&ctx, &mut applied_rx, Command::Del { key }).await
            }
            OpCode::Get => {
                let key = String::from_utf8_lossy(&frame.key).to_string();
                ctx.metrics.reads_total.fetch_add(1, Ordering::Relaxed);
                match ctx.storage.table.get(&key).await {
                    Some(v) => Frame::new(OpCode::Ok, &b""[..], v.into_bytes()),
                    None => Frame::new(OpCode::NotFound, &b""[..], &b""[..]),
                }
            }
            OpCode::RaftRpc => {
                match serde_json::from_slice::<RpcMessage>(&frame.val) {
                    Ok(msg) => {
                        let (reply_tx, reply_rx) = oneshot::channel();
                        if ctx
                            .tx_inbound
                            .send(Envelope::Request(msg, reply_tx))
                            .await
                            .is_err()
                        {
                            return Ok(());
                        }
                        match reply_rx.await {
                            Ok(reply) => {
                                let payload = serde_json::to_vec(&reply).unwrap_or_default();
                                Frame::new(OpCode::RaftRpc, &b""[..], payload)
                            }
                            Err(_) => return Ok(()),
                        }
                    }
                    Err(_) => Frame::new(OpCode::Error, &b""[..], &b"bad rpc payload"[..]),
                }
            }
            _ => Frame::new(OpCode::Error, &b""[..], &b"unexpected opcode"[..]),
        };

        let mut out = BytesMut::new();
        response.encode(&mut out);
        socket.write_all(&out).await?;
    }
}

async fn handle_write(
    ctx: &Arc<ServerContext>,
    applied_rx: &mut watch::Receiver<u64>,
    command: Command,
) -> Frame {
    let started = Instant::now();
    match propose(&ctx.node, applied_rx, command).await {
        Ok(_index) => {
            ctx.metrics.writes_total.fetch_add(1, Ordering::Relaxed);
            ctx.metrics
                .record_write_latency(started.elapsed().as_micros() as u64);
            Frame::new(OpCode::Ok, &b""[..], &b""[..])
        }
        Err(ProposeError::NotLeader(hint)) => {
            ctx.metrics
                .write_errors_total
                .fetch_add(1, Ordering::Relaxed);
            let hint_str = hint
                .and_then(|id| ctx.cluster_addrs.get(&id))
                .map(|a| a.to_string())
                .unwrap_or_default();
            Frame::new(OpCode::NotLeader, &b""[..], hint_str.into_bytes())
        }
        Err(ProposeError::Timeout) => {
            ctx.metrics
                .write_errors_total
                .fetch_add(1, Ordering::Relaxed);
            Frame::new(OpCode::Error, &b""[..], &b"commit timeout"[..])
        }
    }
}
