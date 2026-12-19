use super::*;
use crate::storage::{
    CHUNK_FORMAT_ID, HiddenSlot, MAX_CHUNK_BYTES, SlotCounts, SlotCursor, StagePart,
    export_slot_chunk,
};
use slatedb::config::{CheckpointOptions, CheckpointScope};
use slatedb::object_store::{ObjectStore, path::Path};
use slatedb::{Db, DbReader, DbReaderMode, admin::Admin};
use std::{sync::Arc, time::Duration};

pub(crate) const LIVE_CHUNKS_FORMAT_ID: u8 = 24;
const CURSORS: [u8; 2] = [0x52, 4];
const LEGACY: &[u8] = b"legacy";
const CHECKPOINT_PENDING: &[u8] = b"checkpoint-pending";
const MAX_CHUNK_REPLY: usize = MAX_CHUNK_BYTES + 4 + MAX_PROOF;

struct ChunkReply {
    data: Vec<u8>,
    _permit: tokio::sync::OwnedSemaphorePermit,
}

impl AsRef<[u8]> for ChunkReply {
    fn as_ref(&self) -> &[u8] {
        &self.data
    }
}

pub(crate) struct Fetch {
    pub(crate) slot: u16,
    pub(crate) target: String,
    pub(crate) number: u64,
}

pub(crate) struct Advance {
    proof: Proof,
    number: u64,
    cursors: Bytes,
    checkpoint: Option<(Uuid, u64)>,
}

pub(in crate::cluster) enum Pull {
    Prepared(Proof),
    Pending,
    Waiting,
    Legacy,
    Restart(Proof),
}

pub(crate) struct StageChunk {
    proof: Proof,
    number: u64,
    image: Bytes,
}

pub(in crate::cluster) fn encode_chunk_reply(
    reply: Reply,
    permit: tokio::sync::OwnedSemaphorePermit,
) -> Reply {
    let mut data = Vec::with_capacity(reply.encoded_upper_bound());
    reply.encode(&mut data, crate::resp::Protocol::Resp2);
    Reply::Encoded(Bytes::from_owner(ChunkReply {
        data,
        _permit: permit,
    }))
}

pub(in crate::cluster) type CheckpointStore = (Path, Arc<dyn ObjectStore>);

pub(in crate::cluster) struct CheckpointWork {
    transfer: String,
    state: CheckpointState,
}

enum CheckpointState {
    Opening(tokio::task::JoinHandle<Result<CheckpointReader, StorageError>>),
    Ready(Box<CheckpointReader>),
}

impl CheckpointWork {
    fn start(db: Arc<Db>, store: CheckpointStore, transfer: Transfer) -> Self {
        Self {
            transfer: transfer.proof.id.clone(),
            state: CheckpointState::Opening(tokio::spawn(async move {
                CheckpointReader::open(&db, &store, &transfer).await
            })),
        }
    }

    async fn reader(&mut self) -> Result<Option<&CheckpointReader>, StorageError> {
        if let CheckpointState::Opening(task) = &mut self.state {
            let opened = tokio::time::timeout(Duration::from_millis(50), task).await;
            match opened {
                Ok(Ok(Ok(reader))) => self.state = CheckpointState::Ready(Box::new(reader)),
                Ok(Ok(Err(error))) => return Err(error),
                Ok(Err(_)) => return Err(StorageError::Format),
                Err(_) => return Ok(None),
            }
        }
        match &self.state {
            CheckpointState::Ready(reader) => Ok(Some(reader)),
            CheckpointState::Opening(_) => unreachable!(),
        }
    }

    fn close(self) -> Option<Uuid> {
        match self.state {
            CheckpointState::Opening(task) => {
                task.abort();
                None
            }
            CheckpointState::Ready(reader) => {
                let id = reader.id;
                reader.close();
                Some(id)
            }
        }
    }
}

struct CheckpointReader {
    id: Uuid,
    next: crate::changes::Position,
    reader: DbReader,
}

impl CheckpointReader {
    async fn open(
        db: &Db,
        (path, store): &CheckpointStore,
        transfer: &Transfer,
    ) -> Result<Self, StorageError> {
        let id = if let Some(id) = transfer.checkpoint {
            id
        } else {
            db.create_checkpoint(
                CheckpointScope::All,
                &CheckpointOptions {
                    lifetime: Some(Duration::from_secs(1800)),
                    ..CheckpointOptions::default()
                },
            )
            .await?
            .id
        };
        let reader = DbReader::builder(path.clone(), store.clone())
            .with_db_cache_disabled()
            .with_reader_mode(DbReaderMode::Checkpoint(id))
            .build()
            .await?;
        let next = crate::changes::checkpoint_position(&reader).await?;
        if next.stream.to_string() != transfer.proof.stream
            || next.next < transfer.proof.next
            || transfer.checkpoint.is_some() && next.next != transfer.proof.next
        {
            return Err(StorageError::Format);
        }
        Ok(Self { id, next, reader })
    }

    fn close(self) {
        tokio::spawn(async move {
            if let Err(error) = self.reader.close().await {
                tracing::warn!(%error, "could not close live slot checkpoint reader");
            }
        });
    }
}

fn cursors(start: Option<&SlotCursor>, end: Option<&SlotCursor>) -> Bytes {
    let mut data = BytesMut::new();
    for cursor in [start, end] {
        let bytes = cursor.map(SlotCursor::encode).unwrap_or_default();
        data.put_u32(bytes.len() as u32);
        data.extend_from_slice(&bytes);
    }
    data.freeze()
}

async fn read_cursors(txn: &Txn) -> Result<[Option<SlotCursor>; 2], StorageError> {
    let mut data = txn.raw().get(CURSORS).await?.ok_or(StorageError::Format)?;
    let mut pair = [None, None];
    for cursor in &mut pair {
        if data.remaining() < 4 {
            return Err(StorageError::Format);
        }
        let len = data.get_u32() as usize;
        if len > data.remaining() {
            return Err(StorageError::Format);
        }
        if len > 0 {
            *cursor = Some(SlotCursor::decode(data.split_to(len))?);
        }
    }
    if data.has_remaining() {
        return Err(StorageError::Format);
    }
    Ok(pair)
}

impl State {
    pub(crate) async fn validate_chunks(
        &self,
        txn: &Txn,
        format: &[u8],
    ) -> Result<bool, StorageError> {
        if self
            .topology
            .as_ref()
            .and_then(|topology| topology.node(self.id.as_deref()?))
            .is_some_and(|node| node.parent.is_some())
        {
            // Replication carries the data visibility row, while the
            // transfer state belongs to the primary.
            return Ok(true);
        }
        let mut copying = false;
        let mut receiving = None;
        for transfer in self
            .moves
            .values()
            .filter(|transfer| transfer.chunks.is_some())
        {
            let live = transfer.proof.live;
            if !format.contains(&CHUNK_FORMAT_ID)
                || live && !format.contains(&LIVE_CHUNKS_FORMAT_ID)
            {
                return Ok(false);
            }
            let source_copy = matches!(transfer.phase, Phase::Copying | Phase::Sealed)
                && transfer.chunks != Some(0);
            copying |= source_copy;
            if (live && source_copy) != transfer.checkpoint.is_some() {
                return Ok(false);
            }
            if matches!(
                transfer.phase,
                Phase::Receiving | Phase::CatchingUp | Phase::Prepared
            ) {
                receiving = Some(transfer.proof.slot);
            }
        }
        let cursor_record = txn.raw().get(CURSORS).await?.is_some();
        let hidden = txn.hidden_slots().await?;
        Ok(copying == cursor_record
            && hidden
                .iter()
                .find(|hidden| !hidden.reclaim)
                .map(|hidden| hidden.slot)
                == receiving
            && hidden.iter().all(|hidden| {
                self.moves.get(&hidden.slot).is_some_and(|transfer| {
                    transfer.chunks.is_some()
                        && if hidden.reclaim {
                            matches!(transfer.phase, Phase::Released | Phase::Cancelled)
                        } else {
                            matches!(
                                transfer.phase,
                                Phase::Receiving | Phase::CatchingUp | Phase::Prepared
                            )
                        }
                })
            }))
    }
}

impl Cluster {
    pub(crate) async fn fetch_chunk(&self, engine: &Engine, request: Fetch) -> Option<Reply> {
        let Ok(mut reader) = self.live_export.try_lock() else {
            return Some(retry());
        };
        let Ok(permit) = self.chunk_replies.clone().try_acquire_owned() else {
            return Some(retry());
        };
        let transfer = {
            let state = self.state.read().unwrap();
            state
                .moves
                .get(&request.slot)
                .filter(|transfer| {
                    let phase = if transfer.proof.live {
                        Phase::Copying
                    } else {
                        Phase::Sealed
                    };
                    transfer.phase == phase && transfer.proof.target == request.target
                })
                .cloned()
        };
        let Some(transfer) = transfer else {
            return Some(denied());
        };
        let Some(next) = transfer.chunks else {
            return Some(Reply::bulk(Bytes::from_static(LEGACY)));
        };
        let Some(db) = self.db.upgrade() else {
            return Some(denied());
        };
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let txn = Txn::begin_read_only(&db)?;
            let (start, advance) = if request.number == next {
                if next == 0 {
                    (None, true)
                } else {
                    let [_, Some(cursor)] = read_cursors(&txn).await? else {
                        return Ok(denied());
                    };
                    (Some(cursor), true)
                }
            } else if request.number.checked_add(1) == Some(next) {
                let [start, _] = read_cursors(&txn).await?;
                (start, false)
            } else {
                return Ok(denied());
            };
            let mut proof = transfer.proof.clone();
            let (page, checkpoint) = if proof.live {
                let Some(store) = &self.checkpoint_store else {
                    return Ok(denied());
                };
                if reader
                    .as_ref()
                    .is_none_or(|cached| cached.transfer != proof.id)
                {
                    if let Some(old) = reader.take() {
                        old.close();
                    }
                    *reader = Some(CheckpointWork::start(
                        db.clone(),
                        store.clone(),
                        transfer.clone(),
                    ));
                }
                let work = reader.as_mut().ok_or(StorageError::Format)?;
                let cached = match work.reader().await {
                    Ok(Some(cached)) => cached,
                    Ok(None) => return Ok(Reply::bulk(Bytes::from_static(CHECKPOINT_PENDING))),
                    Err(error) => {
                        tracing::warn!(%error, "could not open live slot checkpoint");
                        if let Some(failed) = reader.take() {
                            failed.close();
                        }
                        return Ok(Reply::bulk(encode(&proof, Bytes::new())?));
                    }
                };
                proof.next = cached.next.next;
                let checkpoint = transfer
                    .checkpoint
                    .is_none()
                    .then_some((cached.id, proof.next));
                (
                    export_slot_chunk(&cached.reader, request.slot, start.as_ref()).await,
                    checkpoint,
                )
            } else {
                (
                    export_slot_chunk(txn.raw(), request.slot, start.as_ref()).await,
                    None,
                )
            };
            let (image, end) = match page {
                Ok(page) => page,
                Err(SlotImageError::Limit) => return Ok(limit()),
                Err(SlotImageError::Storage(error)) => return Err(error),
            };
            drop(txn);
            if advance {
                let cursors = cursors(start.as_ref(), end.as_ref());
                let size = cursors.len() + MAX_PROOF;
                let reply = self
                    .ordered_transfer(
                        engine,
                        Request::Advance(Advance {
                            proof: transfer.proof.clone(),
                            number: request.number,
                            cursors,
                            checkpoint,
                        }),
                        size,
                    )
                    .await;
                if reply != Some(Reply::Simple("OK")) {
                    return Ok(reply.unwrap_or_else(denied));
                }
            }
            if end.is_none()
                && let Some(done) = reader.take()
            {
                done.close();
            }
            Ok::<_, StorageError>(Reply::bulk(encode(&proof, image)?))
        })
        .await;
        Some(match result {
            Ok(Ok(reply @ Reply::Bulk(Some(_)))) => encode_chunk_reply(reply, permit),
            Ok(Ok(reply)) => reply,
            _ => Reply::error("ERR could not read a durable slot chunk"),
        })
    }

    pub(in crate::cluster) async fn ordered_transfer(
        &self,
        engine: &Engine,
        request: Request,
        size: usize,
    ) -> Option<Reply> {
        engine
            .execute(
                Job::Cluster(crate::command::cluster::Request::Transfer(request)),
                size,
            )
            .await
    }

    pub(super) fn advance_chunk(
        state: &mut State,
        txn: &Txn,
        advance: Advance,
    ) -> Result<bool, StorageError> {
        let Some(transfer) = state.moves.get_mut(&advance.proof.slot).filter(|transfer| {
            transfer.proof == advance.proof
                && transfer.phase
                    == if transfer.proof.live {
                        Phase::Copying
                    } else {
                        Phase::Sealed
                    }
                && transfer.chunks == Some(advance.number)
        }) else {
            return Ok(false);
        };
        transfer.chunks = Some(advance.number.checked_add(1).ok_or(StorageError::Format)?);
        if let Some((id, next)) = advance.checkpoint {
            if !transfer.proof.live || advance.number != 0 || next < transfer.proof.next {
                return Ok(false);
            }
            transfer.checkpoint = Some(id);
            transfer.proof.next = next;
        }
        txn.put_cluster_record(&CURSORS, advance.cursors)?;
        Ok(true)
    }

    pub(super) async fn stage_chunk(
        state: &mut State,
        txn: &mut Txn,
        stage: StageChunk,
    ) -> Result<Reply, StorageError> {
        let StageChunk {
            proof,
            number,
            image,
        } = stage;
        let (Some(id), Some(topology)) = (&state.id, &state.topology) else {
            return Ok(denied());
        };
        if !proof.valid(proof.slot)
            || proof.target != *id
            || topology.owner(proof.slot).id != proof.source
            || topology.version.checked_add(1) != Some(proof.version)
            || !topology.can_transfer(proof.slot, id)
            || topology
                .clone()
                .transfer(proof.slot, id, proof.version)
                .is_err()
        {
            return Ok(denied());
        }
        let hidden = txn.hidden_slot(proof.slot).await?;
        let mut hidden = if let Some(transfer) = state
            .moves
            .get(&proof.slot)
            .filter(|transfer| transfer.phase != Phase::Cancelled)
        {
            if transfer.proof != proof
                || transfer.phase != Phase::Receiving
                || transfer.chunks != Some(number)
            {
                return Ok(denied());
            }
            hidden
                .filter(|hidden| hidden.slot == proof.slot && !hidden.reclaim)
                .ok_or(StorageError::Format)?
        } else {
            if number != 0
                || state.pending_transfer()
                || state.moves.len() == MAX_TRANSFERS && !state.moves.contains_key(&proof.slot)
                || hidden.is_some()
                || !txn.slot_empty(proof.slot).await?
            {
                return Ok(denied());
            }
            HiddenSlot {
                slot: proof.slot,
                counts: SlotCounts::default(),
                reclaim: false,
            }
        };
        let complete = match txn
            .install_slot_chunk(proof.slot, image, &mut hidden.counts)
            .await
        {
            Ok(StagePart::Complete) => true,
            Ok(StagePart::More) => false,
            Ok(StagePart::Reclaiming) => {
                return Ok(Reply::error(
                    "TRYAGAIN Kvslate is removing a prior slot copy",
                ));
            }
            Err(StorageError::Format) => return Ok(denied()),
            Err(error) => return Err(error),
        };
        txn.set_hidden_slot(hidden)?;
        if proof.live {
            txn.require_format(super::super::LIVE_TRANSFER_FORMAT_ID);
            txn.require_format(LIVE_CHUNKS_FORMAT_ID);
        }
        state.moves.insert(
            proof.slot,
            Transfer {
                phase: match (complete, proof.live) {
                    (true, true) => Phase::CatchingUp,
                    (true, false) => Phase::Prepared,
                    (false, _) => Phase::Receiving,
                },
                from: None,
                chunks: Some(number.checked_add(1).ok_or(StorageError::Format)?),
                checkpoint: None,
                delta_skip: 0,
                proof,
            },
        );
        Ok(Reply::Simple("OK"))
    }

    pub(super) async fn finish_chunk_export(
        txn: &Txn,
        slot: u16,
        counts: SlotCounts,
    ) -> Result<bool, StorageError> {
        if read_cursors(txn).await?[1].is_some() {
            return Ok(false);
        }
        txn.set_hidden_slot(HiddenSlot {
            slot,
            counts,
            reclaim: true,
        })?;
        Self::clear_chunk_export(txn)?;
        Ok(true)
    }

    pub(in crate::cluster) fn remove_copy_checkpoint(&self, transfer: String, id: Option<Uuid>) {
        if let Some((path, store)) = self.checkpoint_store.clone() {
            let reader = self.live_export.clone();
            tokio::spawn(async move {
                let cached = reader
                    .lock()
                    .await
                    .take_if(|reader| reader.transfer == transfer);
                let cached_id = cached.and_then(CheckpointWork::close);
                if let Some(id) = id.or(cached_id) {
                    let admin = Admin::builder(path, store).build();
                    if let Err(error) = admin.delete_checkpoint(id).await {
                        tracing::warn!(%error, %id, "could not remove live slot checkpoint");
                    }
                }
            });
        }
    }

    pub(in crate::cluster) fn clear_chunk_export(txn: &Txn) -> Result<(), StorageError> {
        txn.delete_cluster_record(&CURSORS)
    }

    pub(in crate::cluster) async fn pull_chunks(
        &self,
        engine: &Engine,
        slot: u16,
        peer: (&str, SocketAddr, &str),
        existing: Option<Transfer>,
        mode: (bool, bool),
    ) -> Option<Result<Pull, Reply>> {
        let (local, endpoint, source) = peer;
        let (live, step) = mode;
        let replication = engine.replication.as_ref()?;
        let slot_text = slot.to_string();
        let mut number = existing
            .as_ref()
            .and_then(|transfer| transfer.chunks)
            .unwrap_or(0);
        let mut previous = existing.map(|transfer| transfer.proof);
        let until = tokio::time::Instant::now() + Duration::from_millis(500);
        loop {
            let text = number.to_string();
            let response = replication
                .slot_request_with_limit(
                    endpoint,
                    source,
                    &[
                        b"CLUSTERX",
                        b"SLOTFETCH2",
                        slot_text.as_bytes(),
                        local.as_bytes(),
                        text.as_bytes(),
                    ],
                    Some(MAX_CHUNK_REPLY),
                )
                .await;
            let response = match response {
                Ok(response) if live && response.as_ref() == CHECKPOINT_PENDING => {
                    if step {
                        return Some(Ok(Pull::Pending));
                    }
                    if tokio::time::Instant::now() >= until {
                        return Some(Ok(Pull::Waiting));
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    continue;
                }
                Ok(response) if response.as_ref() == LEGACY && number == 0 => {
                    return Some(Ok(Pull::Legacy));
                }
                Ok(response) => response,
                Err(error) => {
                    return Some(Err(Reply::error(format!(
                        "ERR offline slot chunk request failed ({error}). Both nodes must support SLOTFETCH2"
                    ))));
                }
            };
            let Ok((proof, image)) = decode(response) else {
                return Some(Err(denied()));
            };
            if proof.slot != slot
                || proof.live != live
                || proof.source != source
                || proof.target != local
                || previous.as_ref().is_some_and(|previous| previous != &proof)
            {
                return Some(Err(denied()));
            }
            if live && image.is_empty() {
                return Some(Ok(Pull::Restart(proof)));
            }
            let complete = image.first() == Some(&1);
            let size = image.len() + MAX_PROOF;
            let reply = self
                .ordered_transfer(
                    engine,
                    Request::StageChunk(StageChunk {
                        proof: proof.clone(),
                        number,
                        image,
                    }),
                    size,
                )
                .await?;
            if reply != Reply::Simple("OK") {
                return Some(Err(reply));
            }
            if complete {
                return Some(Ok(Pull::Prepared(proof)));
            }
            if step {
                return Some(Ok(Pull::Pending));
            }
            previous = Some(proof);
            number = number.checked_add(1)?;
            tokio::task::yield_now().await;
        }
    }
}
