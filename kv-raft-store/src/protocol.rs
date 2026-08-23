//! Zero-copy custom binary protocol.
//!
//! Wire layout of a single frame:
//!
//! ```text
//! [Magic (2B)][OpCode (1B)][KeyLen (2B)][ValLen (4B)][Key bytes][Val bytes]
//! ```
//!
//! We deliberately avoid constructing `FrameHeader` on the wire directly
//! (packed-struct field references are discouraged in safe Rust); instead we
//! read/write each primitive field individually through `bytes::{Buf,BufMut}`,
//! which compiles down to the same unaligned load/store instructions without
//! any `unsafe` in this module.

use bytes::{Buf, BufMut, Bytes, BytesMut};

pub const MAGIC: u16 = 0x5246; // "RF"

/// Documents the on-the-wire header shape. Not directly (de)serialized via
/// `transmute` — see module docs — but kept as the canonical reference type.
#[repr(C, packed)]
pub struct FrameHeader {
    pub magic: u16,
    pub op_code: u8,
    pub key_len: u16,
    pub val_len: u32,
}

pub const HEADER_LEN: usize = 2 + 1 + 2 + 4; // 9 bytes

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OpCode {
    Set = 0x01,
    Get = 0x02,
    Del = 0x03,
    RaftRpc = 0x04,
    // Responses
    Ok = 0x10,
    NotFound = 0x11,
    NotLeader = 0x12,
    Error = 0x13,
}

impl OpCode {
    pub fn from_u8(b: u8) -> Option<OpCode> {
        Some(match b {
            0x01 => OpCode::Set,
            0x02 => OpCode::Get,
            0x03 => OpCode::Del,
            0x04 => OpCode::RaftRpc,
            0x10 => OpCode::Ok,
            0x11 => OpCode::NotFound,
            0x12 => OpCode::NotLeader,
            0x13 => OpCode::Error,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone)]
pub struct Frame {
    pub op_code: OpCode,
    pub key: Bytes,
    pub val: Bytes,
}

impl Frame {
    pub fn new(op_code: OpCode, key: impl Into<Bytes>, val: impl Into<Bytes>) -> Self {
        Self {
            op_code,
            key: key.into(),
            val: val.into(),
        }
    }

    /// Encode this frame into `buf` with zero intermediate allocations beyond
    /// the caller-supplied `BytesMut` (which amortizes growth across calls).
    pub fn encode(&self, buf: &mut BytesMut) {
        buf.reserve(HEADER_LEN + self.key.len() + self.val.len());
        buf.put_u16(MAGIC);
        buf.put_u8(self.op_code as u8);
        buf.put_u16(self.key.len() as u16);
        buf.put_u32(self.val.len() as u32);
        buf.put_slice(&self.key);
        buf.put_slice(&self.val);
    }

    /// Attempt to decode one frame from the *front* of `buf`.
    ///
    /// Returns `Ok(None)` if there is not yet enough data buffered (caller
    /// should read more from the socket and retry) and never copies the
    /// payload out until the full frame is known to be present.
    pub fn decode(buf: &mut BytesMut) -> Result<Option<Frame>, ProtocolError> {
        if buf.len() < HEADER_LEN {
            return Ok(None);
        }
        let mut peek = &buf[..HEADER_LEN];
        let magic = peek.get_u16();
        if magic != MAGIC {
            return Err(ProtocolError::BadMagic(magic));
        }
        let op_byte = peek.get_u8();
        let op_code = OpCode::from_u8(op_byte).ok_or(ProtocolError::BadOpCode(op_byte))?;
        let key_len = peek.get_u16() as usize;
        let val_len = peek.get_u32() as usize;
        let total = HEADER_LEN + key_len + val_len;
        if buf.len() < total {
            return Ok(None);
        }

        buf.advance(HEADER_LEN);
        let key = buf.split_to(key_len).freeze();
        let val = buf.split_to(val_len).freeze();
        Ok(Some(Frame { op_code, key, val }))
    }
}

#[derive(Debug)]
pub enum ProtocolError {
    BadMagic(u16),
    BadOpCode(u8),
    Io(std::io::Error),
}

impl From<std::io::Error> for ProtocolError {
    fn from(e: std::io::Error) -> Self {
        ProtocolError::Io(e)
    }
}

impl std::fmt::Display for ProtocolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProtocolError::BadMagic(m) => write!(f, "bad magic byte: {:#06x}", m),
            ProtocolError::BadOpCode(o) => write!(f, "bad opcode: {:#04x}", o),
            ProtocolError::Io(e) => write!(f, "io error: {e}"),
        }
    }
}
impl std::error::Error for ProtocolError {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip() {
        let mut buf = BytesMut::new();
        let f = Frame::new(OpCode::Set, &b"hello"[..], &b"world"[..]);
        f.encode(&mut buf);
        // simulate a partial read
        let mut partial = buf.split_to(HEADER_LEN + 2);
        assert!(Frame::decode(&mut partial).unwrap().is_none());
        partial.unsplit(buf);
        let decoded = Frame::decode(&mut partial).unwrap().unwrap();
        assert_eq!(decoded.key, &b"hello"[..]);
        assert_eq!(decoded.val, &b"world"[..]);
    }
}
