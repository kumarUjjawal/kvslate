use std::time::Duration;

use bytes::Bytes;

use super::{Command, DataCommand, Spec};
use crate::keyspace::{Effects, WorkBudget};
use crate::resp::Reply;
use crate::storage::{StorageError, Txn};

pub(crate) const MAX_WAIT_KEYS: usize = 32;

#[derive(Debug)]
pub(crate) struct Blocking {
    pub(crate) keys: Vec<Bytes>,
    pub(crate) timeout: Duration,
    pub(crate) operation: Operation,
}

#[derive(Debug)]
pub(crate) enum Operation {
    ListPop {
        left: bool,
        count: Option<i64>,
    },
    ListMove {
        destination: Bytes,
        from_left: bool,
        to_left: bool,
    },
}

impl Blocking {
    pub(super) fn parse(
        keys: Vec<Bytes>,
        timeout: Duration,
        operation: Operation,
    ) -> Result<Command, Reply> {
        if keys.len() > MAX_WAIT_KEYS {
            return Err(Reply::error("ERR Kvslate blocking key limit"));
        }
        Ok(Command::Data(DataCommand::Blocking(Self {
            keys,
            timeout,
            operation,
        })))
    }

    pub(crate) fn timeout_reply(&self) -> Reply {
        Reply::NullArray
    }

    pub(crate) async fn evaluate(
        &mut self,
        txn: &Txn,
        now: i64,
        work: &mut WorkBudget,
        parking: bool,
    ) -> Result<Effects, StorageError> {
        let reply = crate::collections::blocking_list(txn, now, work, self).await?;
        Ok(
            if !parking
                && matches!(self.operation, Operation::ListMove { .. })
                && Self::is_empty(&reply)
            {
                Reply::Bulk(None).into()
            } else {
                reply.into()
            },
        )
    }

    pub(crate) fn is_empty(reply: &Reply) -> bool {
        matches!(reply, Reply::NullArray | Reply::Bulk(None))
    }
}

pub(super) fn get_keys(spec: &Spec, args: &[Bytes]) -> Reply {
    let Ok(Command::Data(DataCommand::Blocking(command))) = (spec.parse)(args.to_vec()) else {
        return Reply::error("ERR Invalid arguments specified for command");
    };
    Reply::Array(command.keys.into_iter().map(Reply::bulk).collect())
}

pub(super) fn seconds(raw: &[u8]) -> Result<Duration, Reply> {
    let invalid = || Reply::error("ERR timeout is not a float or out of range");
    let seconds = std::str::from_utf8(raw)
        .ok()
        .and_then(|raw| raw.parse::<f64>().ok())
        .filter(|seconds| seconds.is_finite())
        .ok_or_else(invalid)?;
    if seconds < 0.0 {
        return Err(Reply::error("ERR timeout is negative"));
    }
    let ms = seconds * 1_000.0;
    if ms >= i64::MAX as f64 {
        return Err(Reply::error("ERR timeout is out of range"));
    }
    Ok(Duration::from_millis(ms as u64))
}
