use std::collections::HashMap;
use std::hash::{BuildHasher, RandomState};
use std::time::{Duration, Instant};

use bytes::Bytes;

use crate::collections::zsets::decode_score;
use crate::command::scans::{CollectionKind, Scan};
use crate::resp::{MAX_REPLY, Reply, score_text};
use crate::storage::{Root, StorageError, Txn, Value};

const CAPACITY: usize = 1024;
const CURSOR_BYTES: usize = 16 * 1024 * 1024;
const LIFETIME: Duration = Duration::from_secs(60);

#[derive(Clone, Default)]
pub(crate) struct Cursors {
    records: HashMap<u64, Cursor>,
    hash: RandomState,
    counter: u64,
}

#[derive(Clone, PartialEq, Eq)]
enum Scope {
    Root,
    Collection {
        kind: CollectionKind,
        key: Bytes,
        generation: u64,
    },
}

#[derive(Clone)]
struct Cursor {
    scope: Scope,
    epoch: u64,
    after: Bytes,
    expires: Instant,
}

impl Cursor {
    fn size(&self) -> usize {
        self.after.len()
            + match &self.scope {
                Scope::Root => 0,
                Scope::Collection { key, .. } => key.len(),
            }
    }
}

impl Cursors {
    pub(crate) async fn page(
        &mut self,
        txn: &Txn,
        scan: Scan,
        now: i64,
    ) -> Result<Reply, StorageError> {
        self.page_at(txn, scan, now, Instant::now()).await
    }

    async fn page_at(
        &mut self,
        txn: &Txn,
        scan: Scan,
        now: i64,
        clock: Instant,
    ) -> Result<Reply, StorageError> {
        self.records.retain(|_, entry| entry.expires > clock);
        let mut skip_expired_fields = false;
        let scope = if let Some((kind, key)) = scan.target {
            let live = txn.load_live(&key, now).await?;
            let generation = match (kind, live.as_ref().map(|root| &root.value)) {
                (_, None) if scan.cursor == 0 => return Ok(reply(0, Vec::new())),
                (
                    CollectionKind::Hash,
                    Some(Value::Hash {
                        generation,
                        deadlines,
                        ..
                    }),
                ) => {
                    skip_expired_fields = deadlines
                        .first_key_value()
                        .is_some_and(|(deadline, _)| *deadline <= now);
                    *generation
                }
                (CollectionKind::Set, Some(Value::Set { generation, .. }))
                | (CollectionKind::SortedSet, Some(Value::Zset { generation, .. })) => *generation,
                (_, Some(_)) if scan.cursor == 0 => return Ok(crate::keyspace::wrong_type()),
                _ => return Ok(invalid_cursor()),
            };
            Scope::Collection {
                kind,
                key,
                generation,
            }
        } else {
            Scope::Root
        };
        let after = if scan.cursor == 0 {
            None
        } else {
            let Some(entry) = self
                .records
                .get(&scan.cursor)
                .filter(|entry| entry.epoch == txn.epoch() && entry.scope == scope)
            else {
                return Ok(invalid_cursor());
            };
            Some(entry.after.clone())
        };
        let mut rows = match &scope {
            Scope::Root => root_rows(txn, after.as_deref()).await?,
            Scope::Collection {
                kind,
                key,
                generation,
            } => match kind {
                CollectionKind::Hash | CollectionKind::Set => {
                    txn.scan_hash_components(key, *generation, after.as_deref())
                        .await?
                }
                CollectionKind::SortedSet => {
                    txn.scan_sorted_members(key, *generation, after.as_deref())
                        .await?
                }
            },
        };
        let mut examined = 0;
        let mut response_bytes = 64;
        let mut items = Vec::new();
        let mut last = after;
        let mut more = false;
        while let Some((name, suffix, value)) = rows.next().await? {
            if examined == scan.hint {
                more = true;
                break;
            }
            let included = scan.pattern.as_ref().is_none_or(|glob| glob.matches(&name))
                && match &scope {
                    Scope::Collection {
                        kind: CollectionKind::Set,
                        ..
                    } => {
                        if !value.is_empty() {
                            return Err(StorageError::Format);
                        }
                        true
                    }
                    Scope::Collection {
                        kind: CollectionKind::Hash,
                        key,
                        generation,
                    } if skip_expired_fields => txn
                        .hash_field_deadline(key, *generation, &name)
                        .await?
                        .is_none_or(|deadline| deadline > now),
                    Scope::Collection { .. } => true,
                    Scope::Root => {
                        let root = Root::decode(value.clone())?;
                        root.is_live(now)
                            && scan.kind.as_ref().is_none_or(|kind| {
                                kind.eq_ignore_ascii_case(root.value.kind().as_bytes())
                                    || matches!(root.value, Value::Json(_))
                                        && kind.eq_ignore_ascii_case(b"ReJSON-RL")
                            })
                    }
                };
            if included {
                let value = match &scope {
                    Scope::Root
                    | Scope::Collection {
                        kind: CollectionKind::Set,
                        ..
                    } => None,
                    Scope::Collection {
                        kind: CollectionKind::Hash,
                        ..
                    } => Some(value),
                    Scope::Collection {
                        kind: CollectionKind::SortedSet,
                        ..
                    } => Some(Bytes::from(score_text(decode_score(&value)?))),
                };
                response_bytes += 16 + name.len();
                if let Some(value) = &value {
                    response_bytes += 16 + value.len();
                }
                if response_bytes > MAX_REPLY {
                    more = true;
                    break;
                }
                items.push(Reply::bulk(name));
                if let Some(value) = value {
                    items.push(Reply::bulk(value));
                }
            }
            last = Some(suffix);
            examined += 1;
        }
        let next = if more {
            let Some(after) = last else {
                return Ok(crate::keyspace::reply_limit());
            };
            let entry = Cursor {
                scope: match scope {
                    Scope::Root => Scope::Root,
                    Scope::Collection {
                        kind,
                        key,
                        generation,
                    } => Scope::Collection {
                        kind,
                        key: Bytes::copy_from_slice(&key),
                        generation,
                    },
                },
                epoch: txn.epoch(),
                // A short slice can share an entire SST block. Retain only its bytes.
                after: Bytes::copy_from_slice(&after),
                expires: clock + LIFETIME,
            };
            let count = self.records.len() - usize::from(scan.cursor != 0);
            let bytes = self
                .records
                .iter()
                .filter(|(token, _)| **token != scan.cursor)
                .map(|(_, cursor)| cursor.size())
                .sum::<usize>();
            if count == CAPACITY || bytes + entry.size() > CURSOR_BYTES {
                return Ok(Reply::error("TRYAGAIN Kvslate scan cursor limit"));
            }
            let token = loop {
                self.counter = self.counter.wrapping_add(1);
                let token = self.hash.hash_one(self.counter);
                if token != 0 && !self.records.contains_key(&token) {
                    break token;
                }
            };
            self.records.insert(token, entry);
            token
        } else {
            0
        };
        self.records.remove(&scan.cursor);
        Ok(reply(next, items))
    }
}

async fn root_rows(
    txn: &Txn,
    after: Option<&[u8]>,
) -> Result<crate::storage::Components, StorageError> {
    txn.scan_roots(after).await
}

pub(crate) async fn keys(txn: &Txn, pattern: &Glob, now: i64) -> Result<Reply, StorageError> {
    const MAX_EXAMINED: usize = 16_384;
    const MAX_MATCHES: usize = 4096;

    let mut rows = root_rows(txn, None).await?;
    let mut items = Vec::new();
    let mut bytes = 16;
    for _ in 0..MAX_EXAMINED {
        let Some((name, _, value)) = rows.next().await? else {
            return Ok(Reply::Array(items));
        };
        if pattern.matches(&name) && Root::decode(value)?.is_live(now) {
            bytes += 16 + name.len();
            if items.len() == MAX_MATCHES || bytes > MAX_REPLY {
                return Ok(crate::keyspace::reply_limit());
            }
            items.push(Reply::bulk(name));
        }
    }
    if rows.next().await?.is_none() {
        Ok(Reply::Array(items))
    } else {
        Ok(Reply::error("ERR Kvslate KEYS exceeds its work limit"))
    }
}

fn reply(cursor: u64, items: Vec<Reply>) -> Reply {
    Reply::Array(vec![Reply::bulk(cursor.to_string()), Reply::Array(items)])
}

fn invalid_cursor() -> Reply {
    Reply::error("ERR invalid, expired or mismatched Kvslate scan cursor")
}

/// Match one byte per input step with a bit for every active pattern position.
pub(crate) struct Glob {
    masks: Box<[u128; 256]>,
    stars: u128,
    end: u128,
}

impl Glob {
    pub(crate) fn compile(bytes: &[u8]) -> Result<Self, Reply> {
        if bytes.len() > 127 {
            return Err(Reply::error(
                "ERR Kvslate MATCH patterns are limited to 127 bytes",
            ));
        }
        let mut masks = Box::new([0u128; 256]);
        let mut stars = 0;
        let mut bit = 1u128;
        let mut pos = 0;
        while pos < bytes.len() {
            let byte = bytes[pos];
            pos += 1;
            match byte {
                b'*' => {
                    stars |= bit;
                    while bytes.get(pos) == Some(&b'*') {
                        pos += 1;
                    }
                }
                b'?' => masks.iter_mut().for_each(|mask| *mask |= bit),
                b'[' => {
                    let mut included = [false; 256];
                    let negate = bytes.get(pos) == Some(&b'^');
                    pos += usize::from(negate);
                    while pos < bytes.len() && bytes[pos] != b']' {
                        let low = literal(bytes, &mut pos);
                        if bytes.get(pos) == Some(&b'-')
                            && bytes.get(pos + 1).is_some_and(|b| *b != b']')
                        {
                            pos += 1;
                            let high = literal(bytes, &mut pos);
                            included[usize::from(low.min(high))..=usize::from(low.max(high))]
                                .fill(true);
                        } else {
                            included[usize::from(low)] = true;
                        }
                    }
                    pos += usize::from(bytes.get(pos) == Some(&b']'));
                    for (mask, included) in masks.iter_mut().zip(included) {
                        if included != negate {
                            *mask |= bit;
                        }
                    }
                }
                b'\\' if pos < bytes.len() => {
                    masks[usize::from(bytes[pos])] |= bit;
                    pos += 1;
                }
                _ => masks[usize::from(byte)] |= bit,
            }
            bit <<= 1;
        }
        Ok(Self {
            masks,
            stars,
            end: bit,
        })
    }

    pub(crate) fn matches(&self, bytes: &[u8]) -> bool {
        let expand = |states: u128| states | ((states & self.stars) << 1);
        let mut states = expand(1);
        for &byte in bytes {
            states =
                expand(((states & self.masks[usize::from(byte)]) << 1) | (states & self.stars));
            if states == 0u128 {
                return false;
            }
        }
        states & self.end != 0u128
    }
}

fn literal(bytes: &[u8], pos: &mut usize) -> u8 {
    if bytes[*pos] == b'\\' && *pos + 1 < bytes.len() {
        *pos += 1;
    }
    let result = bytes[*pos];
    *pos += 1;
    result
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::Root;
    use slatedb::{Db, object_store::memory::InMemory};
    use std::sync::Arc;

    async fn page(cursors: &mut Cursors, db: &Db, token: u64, clock: Instant) -> Reply {
        let txn = Txn::begin(db).unwrap();
        let scan = Scan::parse(
            vec![token.to_string().into(), "COUNT".into(), "1".into()],
            None,
        )
        .expect("valid test scan");
        cursors.page_at(&txn, scan, 0, clock).await.unwrap()
    }

    fn continuation(reply: Reply) -> u64 {
        let Reply::Array(mut parts) = reply else {
            panic!("expected scan page")
        };
        let Reply::Bulk(Some(token)) = parts.remove(0) else {
            panic!("expected bulk cursor")
        };
        std::str::from_utf8(&token).unwrap().parse().unwrap()
    }

    #[tokio::test]
    async fn cursor_expiry_recovers_capacity_and_active_walk_can_continue_when_full() {
        let db = Db::open("cursor-expiry", Arc::new(InMemory::new()))
            .await
            .unwrap();
        let txn = Txn::begin(&db).unwrap();
        for key in [b"a", b"b", b"c"] {
            txn.replace_root(key, None, Some(&Root::string(Bytes::new())))
                .unwrap();
        }
        txn.commit().await.unwrap();

        let start = Instant::now();
        let mut cursors = Cursors::default();
        let first = continuation(page(&mut cursors, &db, 0, start).await);
        let later = start + Duration::from_secs(1);
        let active = continuation(page(&mut cursors, &db, 0, later).await);
        for _ in 2..CAPACITY {
            assert_ne!(continuation(page(&mut cursors, &db, 0, later).await), 0);
        }
        assert_eq!(
            page(&mut cursors, &db, 0, later).await,
            Reply::error("TRYAGAIN Kvslate scan cursor limit")
        );
        let rotated = continuation(page(&mut cursors, &db, active, later).await);
        assert_ne!(rotated, 0);
        assert_eq!(
            page(&mut cursors, &db, active, later).await,
            invalid_cursor()
        );
        assert_eq!(
            page(&mut cursors, &db, first, start + LIFETIME).await,
            invalid_cursor()
        );
        assert_ne!(
            continuation(page(&mut cursors, &db, 0, start + LIFETIME).await),
            0
        );
        db.close().await.unwrap();
    }
}
