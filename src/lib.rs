//! Kvslate is a durable key-value server for Redis clients. It stores data with SlateDB.
//!
//! This crate exists to install the `kvslated`, `kvslate-migrate` and
//! `kvslate-supervisor` programs. The library items are internal to those
//! programs. They have no stability guarantee and can change in each release.

mod admin;
mod bloom;
pub mod changes;
mod cluster;
mod collections;
mod command;
mod engine;
pub mod failover;
mod hashes;
mod json;
mod keyspace;
pub mod operations;
mod pubsub;
mod replication;
mod resp;
mod scan;
mod scripting;
mod search;
pub mod server;
mod session;
mod sortedint;
mod storage;
mod streams;
mod strings;
mod tdigest;
mod telemetry;
mod timeseries;
mod transaction;

use std::sync::LazyLock;
use std::time::Duration;

use slatedb::DbStatus;
use tokio::sync::watch;

/// Latest supported storage format. Stores activate formats as needed.
pub const STORAGE_FORMAT_VERSION: u8 = cluster::failover::FORMAT_ID;

/// Enable SlateDB point-read spans for the qualification process.
pub fn point_read_tracing_enabled() -> bool {
    static ENABLED: LazyLock<bool> =
        LazyLock::new(|| std::env::var("KVSLATE_POINT_READ_TRACE").as_deref() == Ok("1"));
    *ENABLED
}

#[derive(Debug, thiserror::Error)]
pub enum DurabilityError {
    #[error("writer closed")]
    Closed,
    #[error("durability deadline elapsed")]
    Timeout,
}

/// Subscribe before examining the watermark so a flush cannot be missed.
pub async fn wait_durable(
    mut status: watch::Receiver<DbStatus>,
    sequence: u64,
    budget: Duration,
) -> Result<(), DurabilityError> {
    let current = tokio::time::timeout(
        budget,
        status.wait_for(|s| s.close_reason.is_some() || s.durable_seq >= sequence),
    )
    .await
    .map_err(|_| DurabilityError::Timeout)?
    .map_err(|_| DurabilityError::Closed)?;
    if current.close_reason.is_some() {
        return Err(DurabilityError::Closed);
    }
    Ok(())
}

/// Input-only oracles for the separate coverage-guided fuzz package.
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing {
    use bytes::BytesMut;

    pub fn resp(input: &[u8]) {
        use crate::resp::Decoder;

        let complete = Decoder::default().decode(&mut BytesMut::from(input));
        let mut decoder = Decoder::default();
        let mut buffer = BytesMut::new();
        let mut split = Ok(None);
        let chunk_size = input.len().clamp(1, 11);
        for chunk in input.chunks(chunk_size) {
            buffer.extend_from_slice(chunk);
            split = decoder.decode(&mut buffer);
            if !matches!(split, Ok(None)) {
                break;
            }
        }
        assert_eq!(split, complete);
    }

    pub fn records(input: &[u8]) {
        crate::storage::fuzz_records(input);
    }
}
