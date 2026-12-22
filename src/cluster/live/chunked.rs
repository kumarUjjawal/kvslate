use super::{super::transfer::ChunkPull, *};
use crate::storage::{CAUGHT_UP, FINAL, MAX_CHUNK_BYTES};

pub(super) enum LiveImport {
    Reply(Reply),
    Legacy,
}

impl Cluster {
    pub(super) async fn import_live_chunks(
        &self,
        engine: &Engine,
        slot: u16,
        peer: (&str, std::net::SocketAddr, &str),
        existing: Option<Transfer>,
        mode: ImportMode,
    ) -> Option<LiveImport> {
        let (_, endpoint, _) = peer;
        if existing
            .as_ref()
            .is_some_and(|transfer| !transfer.proof.live)
        {
            return Some(LiveImport::Reply(denied()));
        }
        if mode == ImportMode::Abort {
            let Some(transfer) = existing else {
                return Some(LiveImport::Reply(Reply::Simple("OK")));
            };
            if transfer.phase == Phase::Cancelled {
                return Some(LiveImport::Reply(Reply::Simple("OK")));
            }
            let reply = self
                .abort_live_chunks(engine, endpoint, transfer.proof, true)
                .await?;
            return Some(LiveImport::Reply(reply));
        }
        if existing
            .as_ref()
            .is_some_and(|transfer| transfer.phase == Phase::Cancelled)
        {
            let db = self.db.upgrade()?;
            let hidden = match Txn::begin_read_only(&db) {
                Ok(txn) => txn.hidden_slot(slot).await,
                Err(error) => Err(error),
            };
            match hidden {
                Ok(Some(_)) => return Some(LiveImport::Reply(retry())),
                Ok(None) => {}
                Err(_) => return Some(LiveImport::Reply(denied())),
            }
        }
        let existing = existing.filter(|transfer| transfer.phase != Phase::Cancelled);
        let staged = existing.is_some();
        let skip = existing.as_ref().map_or(0, |transfer| transfer.delta_skip);
        let proof = match existing.as_ref() {
            Some(transfer) if transfer.phase == Phase::Active => {
                return Some(LiveImport::Reply(Reply::Simple("OK")));
            }
            Some(transfer) if transfer.phase == Phase::Prepared => {
                let reply = if mode == ImportMode::Prepare {
                    Reply::Simple("OK")
                } else {
                    self.activate_live(engine, endpoint, transfer.proof.clone())
                        .await?
                };
                return Some(LiveImport::Reply(reply));
            }
            Some(transfer) if transfer.phase == Phase::CatchingUp => transfer.proof.clone(),
            Some(transfer) if transfer.phase != Phase::Receiving => {
                return Some(LiveImport::Reply(denied()));
            }
            _ => match self
                .pull_chunks(
                    engine,
                    slot,
                    peer,
                    existing,
                    (true, mode == ImportMode::Step),
                )
                .await?
            {
                Ok(ChunkPull::Legacy) => return Some(LiveImport::Legacy),
                Ok(ChunkPull::Waiting) => return Some(LiveImport::Reply(retry())),
                Ok(ChunkPull::Pending) => {
                    return Some(LiveImport::Reply(Reply::Simple("CONTINUE")));
                }
                Ok(ChunkPull::Prepared(proof)) => match mode {
                    ImportMode::Prepare => return Some(LiveImport::Reply(Reply::Simple("OK"))),
                    ImportMode::Step => return Some(LiveImport::Reply(Reply::Simple("CONTINUE"))),
                    _ => proof,
                },
                Ok(ChunkPull::Restart(proof)) => {
                    let reply = self
                        .abort_live_chunks(engine, endpoint, proof, staged)
                        .await?;
                    return Some(LiveImport::Reply(if reply == Reply::Simple("OK") {
                        Reply::error("ERR live slot snapshot unavailable; transfer aborted")
                    } else {
                        reply
                    }));
                }
                Err(reply) => return Some(LiveImport::Reply(reply)),
            },
        };
        self.catch_up_chunks(engine, endpoint, proof, skip, mode)
            .await
            .map(LiveImport::Reply)
    }

    async fn catch_up_chunks(
        &self,
        engine: &Engine,
        endpoint: std::net::SocketAddr,
        mut proof: Proof,
        mut skip: u32,
        mode: ImportMode,
    ) -> Option<Reply> {
        let replication = engine.replication.as_deref()?;
        let slot_text = proof.slot.to_string();
        let mut fence = mode != ImportMode::Prepare && skip == 0;
        let until = tokio::time::Instant::now() + Duration::from_secs(10);
        loop {
            let cursor = proof.next.to_string();
            let prefix = [
                b"CLUSTERX".as_slice(),
                if fence {
                    b"SLOTLIVEFENCE"
                } else {
                    b"SLOTLIVECATCH"
                },
                slot_text.as_bytes(),
                proof.id.as_bytes(),
                cursor.as_bytes(),
            ];
            let response = if fence {
                replication
                    .slot_request(endpoint, &proof.source, &prefix, true)
                    .await
            } else {
                let skip = skip.to_string();
                let [first, second, third, fourth, fifth] = prefix;
                replication
                    .slot_request_with_limit(
                        endpoint,
                        &proof.source,
                        &[first, second, third, fourth, fifth, skip.as_bytes()],
                        Some(MAX_CHUNK_BYTES + transfer::MAX_PROOF + 4),
                    )
                    .await
            };
            let bytes = match response {
                Ok(bytes) => bytes,
                Err(error) => return Some(Reply::error(format!("ERR {error}"))),
            };
            match bytes.as_ref() {
                RESTART if fence => {
                    fence = false;
                    continue;
                }
                STALE | DELTA_LIMIT => {
                    let message = if bytes.as_ref() == STALE {
                        "ERR live slot change history expired; transfer aborted"
                    } else {
                        "ERR a live slot change record exceeds the part limit; transfer aborted"
                    };
                    let reply = self
                        .abort_live_chunks(engine, endpoint, proof, true)
                        .await?;
                    return Some(if reply == Reply::Simple("OK") {
                        Reply::error(message)
                    } else {
                        reply
                    });
                }
                _ => {}
            }
            let (end, image) = match transfer::decode(bytes) {
                Ok((end, image)) if end.same_move(&proof) && end.next >= proof.next => (end, image),
                _ => return Some(denied()),
            };
            let Some((kind, next_skip)) = delta_progress(&image) else {
                return Some(denied());
            };
            if fence != (kind == FINAL)
                || (end.next, next_skip) < (proof.next, skip)
                || kind == MORE && (end.next, next_skip) == (proof.next, skip)
            {
                return Some(denied());
            }
            let size = image.len() + transfer::MAX_PROOF;
            let reply = ordered(
                engine,
                Request::InstallDelta {
                    proof: end.clone(),
                    previous: (proof.next, skip),
                    image,
                },
                size,
            )
            .await?;
            if reply != Reply::Simple("OK") {
                return Some(reply);
            }
            if kind == FINAL {
                if mode == ImportMode::Step && self.allows_supervised_transfers() {
                    return Some(Reply::Simple("CONTINUE"));
                }
                return self.activate_live(engine, endpoint, end).await;
            }
            if mode == ImportMode::Prepare {
                return Some(Reply::Simple("OK"));
            }
            if mode == ImportMode::Step {
                return Some(Reply::Simple("CONTINUE"));
            }
            if tokio::time::Instant::now() >= until {
                return Some(retry());
            }
            fence = kind == CAUGHT_UP;
            proof = end;
            skip = next_skip;
            tokio::task::yield_now().await;
        }
    }

    async fn abort_live_chunks(
        &self,
        engine: &Engine,
        endpoint: std::net::SocketAddr,
        proof: Proof,
        staged: bool,
    ) -> Option<Reply> {
        let replication = engine.replication.as_deref()?;
        let slot_text = proof.slot.to_string();
        if let Err(error) = replication
            .slot_request(
                endpoint,
                &proof.source,
                &[
                    b"CLUSTERX",
                    b"ABORT",
                    slot_text.as_bytes(),
                    proof.id.as_bytes(),
                ],
                false,
            )
            .await
        {
            return Some(Reply::error(format!("ERR {error}")));
        }
        let slot = proof.slot;
        let token = proof.id.clone();
        let reply = if staged {
            self.ordered_transfer(
                engine,
                transfer::Request::DiscardChunks(proof),
                transfer::MAX_PROOF,
            )
            .await?
        } else {
            Reply::Simple("OK")
        };
        self.finish_slot_abort(slot, &token, reply).await
    }
}
