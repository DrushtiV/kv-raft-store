//! Minimal hand-rolled HTTP/1.1 responder exposing a single `GET /status`
//! JSON endpoint. Deliberately dependency-free (no hyper/axum) since it only
//! ever needs to answer one cheap, read-only request type for the
//! observability dashboard.

use std::net::SocketAddr;
use std::sync::atomic::Ordering;
use std::sync::Arc;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use crate::network::ServerContext;

pub async fn run_http(addr: SocketAddr, ctx: Arc<ServerContext>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    loop {
        let (mut socket, _) = listener.accept().await?;
        let ctx = ctx.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 2048];
            // We only need the request line to route; ignore the rest.
            let n = match socket.read(&mut buf).await {
                Ok(n) if n > 0 => n,
                _ => return,
            };
            let req = String::from_utf8_lossy(&buf[..n]);
            let path = req
                .lines()
                .next()
                .and_then(|l| l.split_whitespace().nth(1))
                .unwrap_or("/");

            let (status, content_type, body) = if path.starts_with("/status") {
                ("200 OK", "application/json", build_status_json(&ctx))
            } else {
                (
                    "404 Not Found",
                    "text/plain",
                    "not found".to_string(),
                )
            };

            let response = format!(
                "HTTP/1.1 {status}\r\n\
                 Content-Type: {content_type}\r\n\
                 Access-Control-Allow-Origin: *\r\n\
                 Connection: close\r\n\
                 Content-Length: {len}\r\n\r\n{body}",
                len = body.len()
            );
            let _ = socket.write_all(response.as_bytes()).await;
        });
    }
}

fn build_status_json(ctx: &ServerContext) -> String {
    let m = &ctx.metrics;
    let peers_json: Vec<String> = ctx
        .cluster_addrs
        .iter()
        .map(|(id, addr)| format!(r#"{{"id":{id},"addr":"{addr}"}}"#))
        .collect();

    let leader = m.leader_id.load(Ordering::Relaxed);
    format!(
        r#"{{"node_id":{node_id},"state":"{state}","current_term":{term},"leader_id":{leader},"commit_index":{commit},"last_log_index":{last_log},"applied_index":{applied},"writes_total":{writes},"reads_total":{reads},"write_errors_total":{werr},"key_count":{keys},"p99_write_latency_us":{p99},"uptime_secs":{uptime},"peers":[{peers}]}}"#,
        node_id = m.node_id,
        state = m.get_state().as_str(),
        term = m.current_term.load(Ordering::Relaxed),
        leader = leader,
        commit = m.commit_index.load(Ordering::Relaxed),
        last_log = m.last_log_index.load(Ordering::Relaxed),
        applied = m.applied_index.load(Ordering::Relaxed),
        writes = m.writes_total.load(Ordering::Relaxed),
        reads = m.reads_total.load(Ordering::Relaxed),
        werr = m.write_errors_total.load(Ordering::Relaxed),
        keys = ctx.storage.table.key_count.load(Ordering::Relaxed),
        p99 = m.p99_write_latency_us(),
        uptime = m.uptime_secs(),
        peers = peers_json.join(",")
    )
}
