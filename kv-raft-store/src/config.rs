//! Hand-rolled CLI parsing (no `clap`) — keeps the dependency tree, and
//! therefore build times, small for a single-binary node.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;

use crate::raft::rpc::NodeId;

pub struct Config {
    pub id: NodeId,
    pub client_addr: SocketAddr,
    pub http_addr: SocketAddr,
    /// Every other node in the cluster (id -> raft/client TCP addr).
    pub peers: HashMap<NodeId, SocketAddr>,
    pub data_dir: PathBuf,
}

impl Config {
    pub fn from_args() -> Self {
        let mut id: Option<NodeId> = None;
        let mut client_addr: Option<SocketAddr> = None;
        let mut http_addr: Option<SocketAddr> = None;
        let mut peers = HashMap::new();
        let mut data_dir = PathBuf::from("./data");

        let args: Vec<String> = std::env::args().collect();
        let mut i = 1;
        while i < args.len() {
            match args[i].as_str() {
                "--id" => {
                    id = Some(args[i + 1].parse().expect("--id must be an integer"));
                    i += 2;
                }
                "--addr" => {
                    client_addr = Some(args[i + 1].parse().expect("--addr must be host:port"));
                    i += 2;
                }
                "--http-addr" => {
                    http_addr = Some(args[i + 1].parse().expect("--http-addr must be host:port"));
                    i += 2;
                }
                "--peers" => {
                    // Format: "2=127.0.0.1:6002,3=127.0.0.1:6003"
                    for entry in args[i + 1].split(',') {
                        let entry = entry.trim();
                        if entry.is_empty() {
                            continue;
                        }
                        let (pid, addr) = entry
                            .split_once('=')
                            .expect("--peers entries must be id=host:port");
                        peers.insert(
                            pid.parse().expect("peer id must be an integer"),
                            addr.parse().expect("peer addr must be host:port"),
                        );
                    }
                    i += 2;
                }
                "--data-dir" => {
                    data_dir = PathBuf::from(&args[i + 1]);
                    i += 2;
                }
                "--help" | "-h" => {
                    print_help();
                    std::process::exit(0);
                }
                other => {
                    eprintln!("unknown argument: {other}");
                    print_help();
                    std::process::exit(1);
                }
            }
        }

        Config {
            id: id.expect("--id is required"),
            client_addr: client_addr.expect("--addr is required"),
            http_addr: http_addr.expect("--http-addr is required"),
            peers,
            data_dir,
        }
    }
}

fn print_help() {
    eprintln!(
        r#"kv-node — Raft key-value store node

USAGE:
    kv-node --id <ID> --addr <HOST:PORT> --http-addr <HOST:PORT> --peers <ID=HOST:PORT,...> --data-dir <PATH>

EXAMPLE (3-node local cluster, run once per node):
    kv-node --id 1 --addr 127.0.0.1:6001 --http-addr 127.0.0.1:7001 \
             --peers 2=127.0.0.1:6002,3=127.0.0.1:6003 --data-dir ./data/node1

    kv-node --id 2 --addr 127.0.0.1:6002 --http-addr 127.0.0.1:7002 \
             --peers 1=127.0.0.1:6001,3=127.0.0.1:6003 --data-dir ./data/node2

    kv-node --id 3 --addr 127.0.0.1:6003 --http-addr 127.0.0.1:7003 \
             --peers 1=127.0.0.1:6001,2=127.0.0.1:6002 --data-dir ./data/node3
"#
    );
}
