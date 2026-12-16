use bytes::{Buf, BufMut, Bytes, BytesMut};
use uuid::Uuid;

use crate::{changes::Position, storage::StorageError};

pub(super) const KEY: [u8; 2] = [0x51, 0];
pub(super) const DATA_END: [u8; 1] = [0x50];
const VERSION: u8 = 1;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Endpoint {
    pub host: String,
    pub port: u16,
}

impl Endpoint {
    pub(crate) fn matches(&self, address: std::net::SocketAddr) -> bool {
        self.port == address.port()
            && self.host.parse::<std::net::IpAddr>().ok() == Some(address.ip())
    }

    pub(crate) fn new(host: &[u8], port: u16) -> Option<Self> {
        let name = std::str::from_utf8(host).ok()?;
        if name.len() > 253 || port == 0 {
            return None;
        }
        let host = name.to_ascii_lowercase();
        tokio_rustls::rustls::pki_types::ServerName::try_from(host.as_str()).ok()?;
        Some(Self { host, port })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Seal {
    pub candidate: Uuid,
    pub end: Position,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Follow {
    pub endpoint: Endpoint,
    pub source: Uuid,
    // A new follow operation invalidates in-flight requests from the old link.
    pub generation: Uuid,
    pub cursor: Option<Position>,
    pub proof: bool,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Mode {
    Primary,
    Fenced(Seal),
    Replica(Follow),
}

#[derive(Clone)]
pub(super) struct State {
    pub id: Uuid,
    pub mode: Mode,
}

impl State {
    pub fn new() -> Self {
        Self {
            id: Uuid::new_v4(),
            mode: Mode::Primary,
        }
    }

    pub fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        out.put_u8(VERSION);
        out.put_u128(self.id.as_u128());
        match &self.mode {
            Mode::Primary => out.put_u8(0),
            Mode::Fenced(seal) => {
                out.put_u8(1);
                out.put_u128(seal.candidate.as_u128());
                put_position(&mut out, seal.end);
            }
            Mode::Replica(follow) => {
                out.put_u8(2);
                out.put_u128(follow.source.as_u128());
                out.put_u128(follow.generation.as_u128());
                out.put_u16(follow.endpoint.port);
                out.put_u8(follow.endpoint.host.len() as u8);
                out.extend_from_slice(follow.endpoint.host.as_bytes());
                out.put_u8(u8::from(follow.proof));
                if let Some(cursor) = follow.cursor {
                    put_position(&mut out, cursor);
                }
            }
        }
        out.freeze()
    }

    pub fn decode(mut bytes: Bytes) -> Result<Self, StorageError> {
        if bytes.len() < 18 || bytes.get_u8() != VERSION {
            return Err(StorageError::Format);
        }
        let id = Uuid::from_u128(bytes.get_u128());
        let mode = match bytes.get_u8() {
            0 if bytes.is_empty() => Mode::Primary,
            1 if bytes.len() == 40 => Mode::Fenced(Seal {
                candidate: Uuid::from_u128(bytes.get_u128()),
                end: take_position(&mut bytes).ok_or(StorageError::Format)?,
            }),
            2 if bytes.len() >= 36 => {
                let source = Uuid::from_u128(bytes.get_u128());
                let generation = Uuid::from_u128(bytes.get_u128());
                let port = bytes.get_u16();
                let length = usize::from(bytes.get_u8());
                if bytes.len() <= length {
                    return Err(StorageError::Format);
                }
                let endpoint =
                    Endpoint::new(&bytes.split_to(length), port).ok_or(StorageError::Format)?;
                let proof = match bytes.get_u8() {
                    0 => false,
                    1 => true,
                    _ => return Err(StorageError::Format),
                };
                let cursor = match bytes.len() {
                    0 if !proof => None,
                    24 => Some(take_position(&mut bytes).ok_or(StorageError::Format)?),
                    _ => return Err(StorageError::Format),
                };
                Mode::Replica(Follow {
                    endpoint,
                    source,
                    generation,
                    cursor,
                    proof,
                })
            }
            _ => return Err(StorageError::Format),
        };
        Ok(Self { id, mode })
    }
}

pub(super) fn put_position(out: &mut impl BufMut, pos: Position) {
    out.put_u128(pos.stream.as_u128());
    out.put_u64(pos.next);
}

pub(super) fn take_position(bytes: &mut impl Buf) -> Option<Position> {
    if bytes.remaining() < 24 {
        return None;
    }
    let stream = Uuid::from_u128(bytes.get_u128());
    let next = bytes.get_u64();
    (next > 0 && !stream.is_nil()).then_some(Position { stream, next })
}
