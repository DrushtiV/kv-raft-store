# kv-raft-store
A high-throughput, fault-tolerant, **Raft-consensus** key-value store written in Rust, with:
 
- a real Raft implementation (leader election, log replication, commit-index advancement, crash recovery) — not a mock,
- a zero-copy custom binary wire protocol built on `bytes::BytesMut`,
- an async Tokio server using `mpsc` message-passing to keep consensus state single-threaded,
- a WAL + `BTreeMap` MemTable storage engine with an `unsafe`-isolated, page-aligned staging buffer,
- a dependency-free HTTP `/status` endpoint, and
- a live blueprint-style **observability dashboard** (`dashboard/index.html`) that polls the cluster and renders topology, log replication timelines, and ops throughput.

This has been built and smoke-tested end-to-end (3-node cluster: real leader election, cross-node replication, follower reads reflecting leader writes, WAL crash recovery) — it is not just scaffolding.

---

## Preview

<img width="1884" height="911" alt="preview" src="https://github.com/user-attachments/assets/c67fb3f0-2f2c-46dc-a287-e356a7c80d4e" />

## 1. Project layout

```text
kv-raft-store/
├── Cargo.toml
├── README.md                 ← you are here
├── src/
│   ├── main.rs                Wires storage + raft + network + http together
│   ├── config.rs               CLI argument parsing (no clap — small deps)
│   ├── protocol.rs             Zero-copy binary frame encode/decode
│   ├── storage.rs              WAL, RawWalBuffer (aligned unsafe buffer), MemTable
│   ├── network.rs              Tokio TCP listener: client ops + peer Raft RPC
│   ├── http.rs                 Minimal hand-rolled HTTP /status endpoint
│   ├── metrics.rs              Lock-free atomic metrics shared with the dashboard
│   ├── raft/
│   │   ├── mod.rs
│   │   ├── node.rs             RaftNode state machine, election loop, replication
│   │   └── rpc.rs               RequestVote / AppendEntries message types
│   └── bin/
│       └── kv_cli.rs            Tiny CLI client (SET/GET/DEL)
├── dashboard/
│   └── index.html               Live cluster dashboard (open directly in a browser)
└── scripts/
    ├── run-cluster.sh           Boots a local 3-node cluster
    └── stop-cluster.sh          Stops it
```

---

## 2. Installation

### 2.1 Prerequisites

You need the Rust toolchain (`rustc` + `cargo`), version 1.75 or newer.

**Option A — via `rustup` (recommended, if you have internet access to `sh.rustup.rs`):**

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
source "$HOME/.cargo/env"
rustc --version   # should print 1.75+ (this project was verified on 1.75.0)
```

**Option B — via your OS package manager (used to build/verify this project):**

```bash
# Debian/Ubuntu
sudo apt-get update && sudo apt-get install -y cargo rustc

# macOS (Homebrew)
brew install rust

# Fedora
sudo dnf install rust cargo
```

### 2.2 Get the project

Unzip the delivered archive (or copy the `kv-raft-store/` directory) and enter it:

```bash
cd kv-raft-store
```

### 2.3 Build

```bash
# Debug build (fast to compile, used for development)
cargo build

# Release build (optimized, use this for real throughput testing)
cargo build --release
```

This produces two binaries:

- `target/{debug,release}/kv-node` — the server
- `target/{debug,release}/kv-cli` — a minimal command-line client

First build downloads and compiles these crates: `tokio`, `bytes`, `serde`, `serde_json`, `rand`. No other network access is required after that (everything else, including the HTTP endpoint and wire protocol, is hand-rolled — no `hyper`/`axum`/`clap` dependency weight).

### 2.4 Run the test suite

```bash
cargo test
```

This runs the protocol frame encode/decode round-trip test (`src/protocol.rs`).

---

## 3. Running a cluster

### 3.1 One command (recommended)

```bash
chmod +x scripts/*.sh          # first time only
./scripts/run-cluster.sh       # debug build
# or
./scripts/run-cluster.sh release
```

This builds the project, then starts 3 nodes locally:

| Node | Client/Raft port | HTTP status port | Data dir     |
|------|-------------------|-------------------|--------------|
| 1    | `127.0.0.1:6001`  | `127.0.0.1:7001`  | `data/node1` |
| 2    | `127.0.0.1:6002`  | `127.0.0.1:7002`  | `data/node2` |
| 3    | `127.0.0.1:6003`  | `127.0.0.1:7003`  | `data/node3` |

Logs go to `logs/node{1,2,3}.log`. Stop everything with:

```bash
./scripts/stop-cluster.sh
```

### 3.2 Manual / multi-machine

Run this once per node, changing `--id`, `--addr`, `--http-addr`, and `--data-dir`, and listing every *other* node under `--peers`:

```bash
# Node 1 (on host A)
./target/release/kv-node \
  --id 1 \
  --addr 0.0.0.0:6001 \
  --http-addr 0.0.0.0:7001 \
  --peers 2=<HOST_B_IP>:6002,3=<HOST_C_IP>:6003 \
  --data-dir ./data/node1

# Node 2 (on host B)
./target/release/kv-node \
  --id 2 \
  --addr 0.0.0.0:6002 \
  --http-addr 0.0.0.0:7002 \
  --peers 1=<HOST_A_IP>:6001,3=<HOST_C_IP>:6003 \
  --data-dir ./data/node2

# Node 3 (on host C)
./target/release/kv-node \
  --id 3 \
  --addr 0.0.0.0:6003 \
  --http-addr 0.0.0.0:7003 \
  --peers 1=<HOST_A_IP>:6001,2=<HOST_B_IP>:6002 \
  --data-dir ./data/node3
```

CLI reference:

```text
kv-node --id <ID> --addr <HOST:PORT> --http-addr <HOST:PORT> --peers <ID=HOST:PORT,...> --data-dir <PATH>
```

Run `kv-node --help` any time to see this again.

**Cluster sizing:** with N nodes, the cluster tolerates ⌊(N-1)/2⌋ failures while staying available (standard Raft majority quorum). 3 nodes tolerate 1 failure; 5 nodes tolerate 2.

---

## 4. Using the store

### 4.1 With the bundled CLI

```bash
./target/debug/kv-cli 127.0.0.1:6001 SET username alice
./target/debug/kv-cli 127.0.0.1:6002 GET username
./target/debug/kv-cli 127.0.0.1:6003 DEL username
```

If you hit a **follower**, you'll see:

```text
NOT_LEADER — retry against: 127.0.0.1:6003
```

Reads (`GET`) are served locally by whichever node you contact (eventually-consistent w.r.t. an in-flight write); writes (`SET`/`DEL`) must go to the current leader — the response tells you where it is.

### 4.2 Check cluster health directly

```bash
curl http://127.0.0.1:7001/status | python3 -m json.tool
```

```json
{
  "node_id": 1,
  "state": "Follower",
  "current_term": 4,
  "leader_id": 3,
  "commit_index": 12,
  "last_log_index": 12,
  "applied_index": 12,
  "writes_total": 5,
  "reads_total": 2,
  "write_errors_total": 0,
  "key_count": 3,
  "p99_write_latency_us": 842,
  "uptime_secs": 91,
  "peers": [ { "id": 1, "addr": "127.0.0.1:6001" }, ... ]
}
```

### 4.3 Wire protocol (for writing your own client)

Every request/response is one frame:

```text
[Magic (2B, 0x5246)][OpCode (1B)][KeyLen (2B)][ValLen (4B)][Key bytes][Val bytes]
```

All integers are big-endian. Request opcodes: `0x01 SET`, `0x02 GET`, `0x03 DEL`, `0x04 RAFT_RPC` (peer-only). Response opcodes: `0x10 OK`, `0x11 NOT_FOUND`, `0x12 NOT_LEADER` (value = leader's address, or empty if unknown), `0x13 ERROR`. See `src/protocol.rs` / `src/bin/kv_cli.rs` for a complete reference implementation.


---

## 5. The observability dashboard

Open `dashboard/index.html` directly in any modern browser (double-click it, or `open dashboard/index.html` / `xdg-open dashboard/index.html`) — it's a static file, no build step or server needed for the dashboard itself.

By default it polls `127.0.0.1:7001,127.0.0.1:7002,127.0.0.1:7003` every second. Edit the address list in the top-right box (comma-separated `host:port` HTTP addresses) and click **Connect** to point it at a different cluster, including a remote one — each node's `/status` endpoint sends permissive CORS headers so cross-origin polling from the local HTML file works out of the box.

It shows:

- **Cluster Topology** — every node's role (Leader / Follower / Candidate / Unreachable), term, commit/applied indices, and key count.
- **Log Replication Timeline** — a per-node track of log entries, colored by committed vs. uncommitted, flagging any follower lagging behind the leader's commit index.
- **Key-Value Operations Monitor** — live writes/sec and reads/sec, write tail latency (p99), and cumulative write errors (mostly `NOT_LEADER` redirects from misdirected writes).

Try it live: start the cluster (§3.1), open the dashboard, then in another terminal run a burst of writes and watch the timeline and throughput sparklines move:

```bash
for i in $(seq 1 50); do ./target/debug/kv-cli 127.0.0.1:6001 SET "key$i" "val$i"; done
```

---

## 6. Design notes (mapping back to the spec)

| Design | Reasoning |
| -------- | -------- |
| *Leader Election* (`src/raft/node.rs`): | nodes start `Follower`, use a randomized `150–300ms` election timeout (`RaftNode::random_timeout`), and transition `Follower → Candidate → Leader` exactly as specified, with split-vote protection from the randomization plus a strict one-vote-per-term rule. |
| *Log Replication*: | writes are a single-writer flow — `raft::node::propose` (called only on the Leader) appends to the in-memory log, `AppendEntries` RPCs go out to followers via `replicate_to`, and `commit_index` advances once a majority (`⌊N/2⌋ + 1`) acknowledges (`on_append_entries_resp`), following the Raft §5.4.2 current-term safety rule.  |
| *Storage Engine*:| `storage.rs` implements the WAL + `BTreeMap` MemTable design exactly as described, including the page-aligned `RawWalBuffer` with `unsafe` isolated strictly to `allocate_aligned`/`push`/`Drop` (bounds-checked before every pointer op) — this is the staging point where you'd swap in real `O_DIRECT` or `memmap2`-backed I/O without touching any other module. |
| *Zero-Copy Protocol*:| `protocol.rs` implements the exact frame layout from the spec (`Magic/OpCode/KeyLen/ValLen/Payload`) using `bytes::BytesMut` with no intermediate allocations during decode — `Frame::decode` only copies once the full frame is confirmed present. |
| *Async Concurrency*:| the consensus state machine is mutated only inside `RaftNode::run_election_loop`'s `tokio::select!`, driven by an `mpsc::Receiver<Envelope>` — exactly the message-passing isolation pattern from the spec — so there's a single logical owner of Raft state despite many concurrent client/peer connections. (Client-write tasks briefly take the same `tokio::sync::Mutex<RaftNode>` only to append+kick off replication, then release it and await a `watch` channel for commit — this keeps the hot append path uncontended while still letting `propose()` be called concurrently from any connection.) |
| *Peer RPC transport*: | Raft `RequestVote`/`AppendEntries` are sent as `RAFT_RPC` (`0x04`) frames carrying a JSON-encoded payload over the same zero-copy framing — this keeps one wire format for the whole system while avoiding hand-rolling a second binary schema for every Raft message variant.|
| *Observability*: | `metrics.rs` is a set of atomics updated inline by the Raft/storage hot paths (no locks on the read side), served as JSON by the dependency-free `http.rs`, and rendered by `dashboard/index.html`. |

---

## 7. Known limitations / what you'd add for production

- **Log compaction / snapshots**: the WAL grows unboundedly; `storage.rs` has `MemTable::snapshot()`/`load_snapshot()` primitives ready, but periodic snapshot-and-truncate isn't wired up yet.
- **Cluster membership changes**: peers are fixed at startup via `--peers`; joint-consensus reconfiguration (Raft §6) isn't implemented.
- **Client write routing**: a write to a non-leader returns `NOT_LEADER` with a hint rather than transparently proxying — simpler and more predictable for a demo/reference implementation, but a production client library would retry automatically.
- **Batching**: each client write currently triggers an immediate `AppendEntries` round rather than being batched with concurrent writes — fine at moderate throughput, but a real high-throughput deployment would coalesce.
- **TLS / auth**: none — this is a reference implementation for a trusted network.
