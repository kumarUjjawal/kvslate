use bytes::Bytes;
use serde::{Deserialize, Serialize};
use slatedb::{Db, DbSnapshot};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use crate::keyspace::Scope;
use crate::resp::Reply;
use crate::storage::{StorageError, Txn, codec};

use super::{Definition, Kind, Scan, limit};

const CATALOG: [u8; 2] = [1, 0x18];
const RETIRED: [u8; 2] = [1, 0x19];
const DOCUMENTS: u8 = 0x45;
const INDEXES: usize = 16;
const INDEXES_PER_DB: usize = 4;
const BUILD_PAGE: usize = 16;
const RECLAIM_PAGE: usize = 64;

#[derive(Clone, Debug)]
pub(super) struct Index {
    name: Bytes,
    namespace: u64,
    pub(super) state: State,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(super) struct State {
    generation: u64,
    epoch: u64,
    pub(super) schema: Definition,
    build: Option<Build>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
struct Build {
    snapshot: u64,
    examined: u64,
    cursor: Vec<u8>,
}

fn catalog_prefix(namespace: u64) -> Vec<u8> {
    let mut key = CATALOG.to_vec();
    key.extend_from_slice(&namespace.to_be_bytes());
    key
}

impl Index {
    fn key(&self) -> Vec<u8> {
        catalog_key(self.namespace, &self.name)
    }

    fn store(&self, txn: &Txn) -> Result<(), StorageError> {
        let row = serde_json::to_vec(&self.state).map_err(|_| StorageError::Format)?;
        txn.search_put(self.key(), row)
    }

    pub(super) fn ready(&self) -> bool {
        self.state.build.is_none()
    }

    fn retire(&self, txn: &Txn, epoch: Option<u64>) -> Result<(), StorageError> {
        let prefix = document_prefix(self.state.generation, epoch);
        let mut key = RETIRED.to_vec();
        key.extend_from_slice(&prefix);
        txn.search_put(key, Bytes::new())
    }

    pub(super) async fn documents(&self, txn: &Txn) -> Result<Scan, StorageError> {
        let prefix = document_prefix(self.state.generation, Some(self.state.epoch));
        txn.search_scan(&prefix).await
    }

    pub(super) fn info(&self) -> Reply {
        let mut info = vec![
            Reply::Simple("index_name"),
            Reply::bulk(self.name.clone()),
            Reply::Simple("index_definition"),
            Reply::Array(vec![
                Reply::Simple("key_type"),
                Reply::bulk(match self.state.schema.kind {
                    Kind::Hash => "hash",
                    Kind::Json => "ReJSON-RL",
                }),
                Reply::Simple("prefixes"),
                Reply::Array(
                    self.state
                        .schema
                        .prefixes
                        .iter()
                        .cloned()
                        .map(Reply::bulk)
                        .collect(),
                ),
            ]),
            Reply::Simple("fields"),
            Reply::Array(
                self.state
                    .schema
                    .fields
                    .iter()
                    .map(|field| field.info())
                    .collect(),
            ),
        ];
        if let Some(build) = &self.state.build {
            info.extend([
                Reply::Simple("indexing"),
                Reply::Boolean(true),
                Reply::Simple("snapshot_sequence"),
                Reply::Integer(build.snapshot as i64),
                Reply::Simple("documents_examined"),
                Reply::Integer(build.examined as i64),
            ]);
        }
        Reply::Array(info)
    }
}

pub(super) fn document_prefix(generation: u64, epoch: Option<u64>) -> Vec<u8> {
    let mut key = vec![DOCUMENTS];
    key.extend_from_slice(&generation.to_be_bytes());
    if let Some(epoch) = epoch {
        key.extend_from_slice(&epoch.to_be_bytes());
    }
    key
}

fn document_key(index: &Index, document: &[u8]) -> Vec<u8> {
    let mut row = document_prefix(index.state.generation, Some(index.state.epoch));
    row.extend_from_slice(document);
    row
}

fn catalog_key(namespace: u64, name: &[u8]) -> Vec<u8> {
    let mut key = catalog_prefix(namespace);
    key.extend_from_slice(name);
    key
}

fn decode_state(row: &[u8]) -> Result<State, StorageError> {
    serde_json::from_slice(row).map_err(|_| StorageError::Format)
}

pub(super) async fn get(
    txn: &Txn,
    scope: Scope,
    name: Bytes,
) -> Result<Option<Index>, StorageError> {
    let namespace = scope.namespace.0;
    let Some(row) = txn.search_get(catalog_key(namespace, &name)).await? else {
        return Ok(None);
    };
    let state = decode_state(&row)?;
    if state.epoch != scope.epoch {
        return Err(StorageError::Format);
    }
    Ok(Some(Index {
        name,
        namespace,
        state,
    }))
}

async fn indexes(txn: &Txn) -> Result<Vec<Index>, StorageError> {
    let mut scan = txn.search_scan(&CATALOG).await?;
    let mut indexes = Vec::new();
    while let Some(row) = scan.next().await? {
        let namespace = codec::read_u64(row.key.get(..8).ok_or(StorageError::Format)?)?;
        if indexes.len() == INDEXES {
            return Err(StorageError::Format);
        }
        indexes.push(Index {
            namespace,
            name: row.key.slice(8..),
            state: decode_state(&row.value)?,
        });
    }
    Ok(indexes)
}

pub(super) async fn create(
    txn: &Txn,
    scope: Scope,
    name: Bytes,
    schema: Definition,
) -> Result<Reply, StorageError> {
    let namespace = scope.namespace.0;
    let existing = indexes(txn).await?;
    if existing
        .iter()
        .any(|index| index.namespace == namespace && index.name == name)
    {
        return Ok(Reply::error("ERR index already exists"));
    }
    if existing.len() == INDEXES
        || existing
            .iter()
            .filter(|index| index.namespace == namespace)
            .count()
            == INDEXES_PER_DB
    {
        return Ok(limit());
    }
    let index = Index {
        name,
        namespace,
        state: State {
            generation: txn.allocate_generation().await?,
            epoch: scope.epoch,
            schema,
            build: Some(Build {
                snapshot: txn.snapshot_seq(),
                examined: 0,
                cursor: Vec::new(),
            }),
        },
    };
    txn.require_format(super::FORMAT_ID);
    index.store(txn)?;
    Ok(Reply::Simple("OK"))
}

pub(super) async fn list(txn: &Txn, scope: Scope) -> Result<Reply, StorageError> {
    let mut scan = txn.search_scan(&catalog_prefix(scope.namespace.0)).await?;
    let mut names = Vec::new();
    while let Some(row) = scan.next().await? {
        if decode_state(&row.value)?.build.is_none() {
            names.push(Reply::bulk(row.key));
        }
    }
    Ok(Reply::Array(names))
}

pub(super) async fn drop_index(
    txn: &Txn,
    scope: Scope,
    name: Bytes,
) -> Result<Reply, StorageError> {
    let Some(index) = get(txn, scope, name).await? else {
        return Ok(super::missing());
    };
    txn.search_delete(index.key())?;
    index.retire(txn, None)?;
    Ok(Reply::Simple("OK"))
}

// Loaded once for an ordered transaction. Only root creation, deletion and
// epoch changes need to touch the document index. Field reads use the same Txn.
#[derive(Clone)]
pub(crate) struct Writes(Arc<Vec<Index>>);

impl Writes {
    pub(crate) async fn load(txn: &Txn) -> Result<Option<Self>, StorageError> {
        let indexes = indexes(txn).await?;
        Ok((!indexes.is_empty()).then(|| Self(Arc::new(indexes))))
    }

    pub(crate) fn root(
        &self,
        txn: &Txn,
        epoch: u64,
        key: &[u8],
        present: bool,
    ) -> Result<(), StorageError> {
        for index in self.0.iter() {
            if index.state.epoch == epoch && index.state.schema.matches(key) {
                let row = document_key(index, key);
                if present {
                    txn.search_put(row, Bytes::new())?;
                } else {
                    txn.search_delete(row)?;
                }
            }
        }
        Ok(())
    }

    pub(crate) fn rotate(
        &mut self,
        txn: &Txn,
        namespace: u64,
        epoch: u64,
        next: Option<u64>,
    ) -> Result<(), StorageError> {
        if !self.0.iter().any(|index| index.namespace == namespace) {
            return Ok(());
        }
        let indexes = Arc::make_mut(&mut self.0);
        for index in indexes.iter_mut() {
            if index.namespace != namespace {
                continue;
            }
            if let Some(next) = next {
                index.retire(txn, Some(epoch))?;
                index.state.epoch = next;
                index.state.build = None;
                index.store(txn)?;
            } else {
                txn.search_delete(index.key())?;
                index.retire(txn, None)?;
            }
        }
        if next.is_none() {
            indexes.retain(|index| index.namespace != namespace);
        }
        Ok(())
    }
}

#[derive(Default)]
pub(crate) struct Maintenance {
    building: Option<(u64, Arc<DbSnapshot>)>,
}

impl Maintenance {
    pub(crate) async fn resume(
        txn: &Txn,
        enabled: bool,
    ) -> Result<(Option<Writes>, bool), StorageError> {
        if !enabled {
            return Ok((None, false));
        }
        let writes = Writes::load(txn).await?;
        let active = writes.is_some() || txn.search_scan(&RETIRED).await?.next().await?.is_some();
        Ok((writes, active))
    }

    pub(crate) async fn tick(&mut self, db: &Db, txn: &Txn) -> Result<bool, StorageError> {
        let indexes = indexes(txn).await?;
        if let Some(mut index) = indexes.iter().find(|i| !i.ready()).cloned() {
            let generation = index.state.generation;
            if self
                .building
                .as_ref()
                .is_none_or(|(id, _)| *id != generation)
            {
                self.building = Some((generation, db.snapshot()?));
            }
            let (_, snapshot) = self.building.as_ref().unwrap();
            let build = index.state.build.as_mut().unwrap();
            build.snapshot = snapshot.seq();

            let prefix = codec::row_prefix(codec::ROOT, index.state.epoch);
            let start = if build.cursor.is_empty() {
                Unbounded
            } else {
                Excluded(build.cursor.as_slice())
            };
            let mut roots = snapshot.scan_prefix(&prefix, (start, Unbounded)).await?;
            let mut bytes = 0;
            for _ in 0..BUILD_PAGE {
                let Some(row) = roots.next().await? else {
                    index.state.build = None;
                    self.building = None;
                    break;
                };
                let (_, key) = codec::change_root_key(&row.key)?.ok_or(StorageError::Format)?;
                let build = index.state.build.as_mut().unwrap();
                build.cursor = row.key[prefix.len()..].to_vec();
                build.examined = build.examined.saturating_add(1);
                bytes += row.value.len() + row.key.len();
                // The snapshot enumerates pre-existing keys. Each page uses the
                // latest row in engine order so it cannot undo a later deletion.
                if index.state.schema.matches(&key)
                    && txn.search_root_exists(index.state.epoch, &key).await?
                {
                    txn.search_put(document_key(&index, &key), Bytes::new())?;
                }
                if bytes >= crate::resp::MAX_REPLY {
                    break;
                }
            }
            index.store(txn)?;
        } else {
            self.building = None;
        }

        let mut jobs = txn.search_scan(&RETIRED).await?;
        let Some(job) = jobs.next().await? else {
            return Ok(!indexes.is_empty());
        };
        let mut rows = txn.search_scan(&job.key).await?;
        for _ in 0..RECLAIM_PAGE {
            let Some(row) = rows.next().await? else {
                let mut key = RETIRED.to_vec();
                key.extend_from_slice(&job.key);
                txn.search_delete(key)?;
                break;
            };
            let mut key = job.key.to_vec();
            key.extend_from_slice(&row.key);
            txn.search_delete(key)?;
        }
        Ok(true)
    }
}
