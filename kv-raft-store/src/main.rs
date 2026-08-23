mod config;
mod http;
mod metrics;
mod network;
mod protocol;
mod raft;
mod storage;

use std::sync::Arc;

use tokio::sync::{mpsc, watch, Mutex};

use crate::config::Config;
use crate::metrics::Metrics;
use crate::network::ServerContext;
use crate::raft::{Envelope, RaftNode};
use crate::storage::{Storage, Wal};

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let cfg = Config::from_args();

    println!(
        "[node {}] starting — client/raft {} | http {} | data-dir {}",
        cfg.id,
        cfg.client_addr,
        cfg.http_addr,
        cfg.data_dir.display()
    );

    // --- Storage: recover MemTable from WAL, and separately reload the raw
    // entries so the Raft log itself can be reconstructed on restart. ---
    let storage = Arc::new(Storage::open(&cfg.data_dir).await?);
    let recovered_entries = Wal::replay(&cfg.data_dir)?;
    let recovered_last_index = recovered_entries.last().map(|e| e.index).unwrap_or(0);
    println!(
        "[node {}] recovered {} log entries ({} keys) from {}",
        cfg.id,
        recovered_entries.len(),
        storage.table.key_count.load(std::sync::atomic::Ordering::Relaxed),
        cfg.data_dir.display()
    );

    let metrics = Arc::new(Metrics::new(cfg.id));

    // Commit channel: RaftNode -> applier task (WAL persist + MemTable apply).
    let (tx_commit, mut rx_commit) = mpsc::unbounded_channel();
    // RPC envelope channel: shared by outbound-reply loopback (node.rs) and
    // inbound peer requests (network.rs) -> consumed by the election loop.
    let (tx_rpc, rx_rpc) = mpsc::channel::<Envelope>(256);
    // Applied-index watch: lets client-write tasks await their entry's commit.
    let (applied_tx, _applied_rx0) = watch::channel(recovered_last_index);

    let node = RaftNode::new(
        cfg.id,
        cfg.peers.clone(),
        tx_commit,
        tx_rpc.clone(),
        metrics.clone(),
        recovered_entries,
    );
    let shared_node = Arc::new(Mutex::new(node));

    // Applier task: the only writer of the WAL / MemTable after startup
    // recovery, decoupled from the consensus loop via `tx_commit`.
    {
        let storage = storage.clone();
        let metrics = metrics.clone();
        let applied_tx = applied_tx.clone();
        tokio::spawn(async move {
            while let Some(entry) = rx_commit.recv().await {
                if let Err(e) = storage.persist(&entry) {
                    eprintln!("WAL persist error: {e}");
                    continue;
                }
                storage.table.apply(&entry.command).await;
                metrics
                    .applied_index
                    .store(entry.index, std::sync::atomic::Ordering::Relaxed);
                let _ = applied_tx.send(entry.index);
            }
        });
    }

    // Full cluster address map (peers + self), for dashboard topology and
    // NotLeader hints.
    let mut cluster_addrs = cfg.peers.clone();
    cluster_addrs.insert(cfg.id, cfg.client_addr);

    let ctx = Arc::new(ServerContext {
        node: shared_node.clone(),
        storage: storage.clone(),
        metrics: metrics.clone(),
        applied_tx: applied_tx.clone(),
        tx_inbound: tx_rpc.clone(),
        cluster_addrs,
    });

    let election_task = tokio::spawn(RaftNode::run_election_loop(shared_node.clone(), rx_rpc));
    let listener_task = {
        let ctx = ctx.clone();
        let addr = cfg.client_addr;
        tokio::spawn(async move {
            if let Err(e) = network::run_listener(addr, ctx).await {
                eprintln!("client/raft listener error: {e}");
            }
        })
    };
    let http_task = {
        let ctx = ctx.clone();
        let addr = cfg.http_addr;
        tokio::spawn(async move {
            if let Err(e) = http::run_http(addr, ctx).await {
                eprintln!("http listener error: {e}");
            }
        })
    };

    println!(
        "[node {}] ready — GET http://{}/status for live metrics",
        cfg.id, cfg.http_addr
    );

    let _ = tokio::join!(election_task, listener_task, http_task);
    Ok(())
}
