//! `kv-cli` — tiny interactive/one-shot client for the store.
//!
//! Usage:
//!   kv-cli <host:port> SET <key> <value>
//!   kv-cli <host:port> GET <key>
//!   kv-cli <host:port> DEL <key>
//!
//! On `NOT_LEADER`, prints the leader hint returned by the node so you can
//! retry against the right address (real client libraries would do this
//! retry loop automatically).

use bytes::BytesMut;
use std::io::{Read, Write};
use std::net::TcpStream;

// Re-declare the wire format here so this binary has zero dependency on the
// server crate's internal modules — a real client library would ship this
// as its own small crate.
const MAGIC: u16 = 0x5246;
const OP_SET: u8 = 0x01;
const OP_GET: u8 = 0x02;
const OP_DEL: u8 = 0x03;

fn encode(op: u8, key: &[u8], val: &[u8]) -> BytesMut {
    let mut buf = BytesMut::with_capacity(9 + key.len() + val.len());
    buf.extend_from_slice(&MAGIC.to_be_bytes());
    buf.extend_from_slice(&[op]);
    buf.extend_from_slice(&(key.len() as u16).to_be_bytes());
    buf.extend_from_slice(&(val.len() as u32).to_be_bytes());
    buf.extend_from_slice(key);
    buf.extend_from_slice(val);
    buf
}

fn op_name(code: u8) -> &'static str {
    match code {
        0x10 => "OK",
        0x11 => "NOT_FOUND",
        0x12 => "NOT_LEADER",
        0x13 => "ERROR",
        _ => "UNKNOWN",
    }
}

fn main() -> std::io::Result<()> {
    let args: Vec<String> = std::env::args().collect();
    if args.len() < 4 {
        eprintln!("usage: kv-cli <host:port> <SET|GET|DEL> <key> [value]");
        std::process::exit(1);
    }
    let addr = &args[1];
    let cmd = args[2].to_uppercase();
    let key = args[3].as_bytes();
    let val = args.get(4).map(|s| s.as_bytes().to_vec()).unwrap_or_default();

    let op = match cmd.as_str() {
        "SET" => OP_SET,
        "GET" => OP_GET,
        "DEL" => OP_DEL,
        other => {
            eprintln!("unknown command: {other}");
            std::process::exit(1);
        }
    };

    let frame = encode(op, key, &val);
    let mut stream = TcpStream::connect(addr)?;
    stream.write_all(&frame)?;

    let mut header = [0u8; 9];
    stream.read_exact(&mut header)?;
    let opcode = header[2];
    let key_len = u16::from_be_bytes([header[3], header[4]]) as usize;
    let val_len = u32::from_be_bytes([header[5], header[6], header[7], header[8]]) as usize;
    let mut payload = vec![0u8; key_len + val_len];
    stream.read_exact(&mut payload)?;

    let status = op_name(opcode);
    let body = String::from_utf8_lossy(&payload[key_len..]);
    match status {
        "NOT_LEADER" => println!("NOT_LEADER — retry against: {}", body),
        "OK" if !body.is_empty() => println!("OK {}", body),
        other => println!("{other}"),
    }
    Ok(())
}
