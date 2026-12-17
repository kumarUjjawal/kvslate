use crate::command::DataCommand;
use crate::command::keys::{Expiration, ExpireOptions, KeyCommand, NamespaceCommand, Relocation};
use crate::resp::{MAX_REPLY, Reply};
use crate::storage::{
    HashDeadlines, NAMESPACE_LIMIT, NAMESPACE_NAME_LIMIT, NAMESPACE_TOKEN_LIMIT, NamespaceRecord,
    Root, StorageError, Txn, Value,
};
use bytes::Bytes;
use std::hash::{BuildHasher, RandomState};
use subtle::ConstantTimeEq;

pub(crate) fn wrong_type() -> Reply {
    Reply::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct NamespaceId(pub(crate) u64);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Scope {
    pub(crate) namespace: NamespaceId,
    pub(crate) epoch: u64,
}

impl Scope {
    #[cfg(test)]
    pub(crate) const DEFAULT: Self = Self {
        namespace: NamespaceId(0),
        epoch: 0,
    };
}

const DEFAULT_NAMESPACE_NAME: &[u8] = b"__namespace";

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Access {
    pub(crate) namespace: u64,
    pub(crate) revision: Option<u64>,
    pub(crate) image: u64,
}

impl Access {
    pub(crate) async fn authorized(self, txn: &Txn) -> Result<bool, StorageError> {
        match self.revision {
            None => Ok(true),
            Some(revision) => Ok(txn
                .namespace(self.namespace)
                .await?
                .is_some_and(|record| record.revision == revision)),
        }
    }
}

pub(crate) async fn authenticate_namespace(
    txn: &Txn,
    token: &[u8],
) -> Result<Option<Access>, StorageError> {
    if token.is_empty() || token.len() > NAMESPACE_TOKEN_LIMIT {
        return Ok(None);
    }
    let namespaces = txn.namespaces().await?;
    Ok(namespaces
        .into_iter()
        .find(|record| bool::from(record.token.as_ref().ct_eq(token)))
        .map(|record| Access {
            namespace: record.id,
            revision: Some(record.revision),
            image: 0,
        }))
}

pub(crate) fn revoked_token() -> Reply {
    Reply::error("NOAUTH Kvslate namespace authentication has expired.")
}

// Blocking commands will define the first wake events.
pub(crate) enum WaitKey {}

pub(crate) struct Effects {
    pub(crate) reply: Reply,
    pub(crate) wake: Vec<WaitKey>,
    pub(crate) pushes: Vec<crate::pubsub::Push>,
}

impl From<Reply> for Effects {
    fn from(reply: Reply) -> Self {
        Self {
            reply,
            wake: Vec::new(),
            pushes: Vec::new(),
        }
    }
}

impl Effects {
    pub(crate) fn into_reply(self) -> Reply {
        debug_assert!(self.wake.is_empty() && self.pushes.is_empty());
        self.reply
    }
}

/// Existing per-operation ceilings for handlers that perform bounded work.
pub(crate) struct WorkBudget {
    pub(crate) rows: i64,
    pub(crate) temporary_bytes: usize,
    pub(crate) mutations: i64,
    pub(crate) reply_bytes: usize,
}

impl Default for WorkBudget {
    fn default() -> Self {
        Self {
            rows: 4096,
            temporary_bytes: MAX_REPLY,
            mutations: 4096,
            reply_bytes: MAX_REPLY,
        }
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    scope: Scope,
    command: DataCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    match command {
        DataCommand::String(command) => {
            crate::strings::evaluate(txn, scope, command, now, work).await
        }
        DataCommand::Search(request) => Ok(crate::search::evaluate(txn, scope, request, now)
            .await?
            .into()),
        DataCommand::Json(command) => crate::json::evaluate(txn, scope, command, now, work).await,
        DataCommand::Key(command) => evaluate_key(txn, scope, command, now, work).await,
        DataCommand::Inspect(key, command) => {
            crate::telemetry::inspect(txn, &key, command, now, work).await
        }
        DataCommand::Hash(key, command) => {
            crate::hashes::evaluate(txn, scope, &key, command, now, work).await
        }
        DataCommand::TimeSeries(command) => {
            crate::timeseries::evaluate(txn, scope, command, now, work).await
        }
        DataCommand::TDigest(key, command) => {
            crate::tdigest::evaluate(txn, scope, &key, command, now, work).await
        }
        DataCommand::SortedInt(key, command) => {
            crate::sortedint::evaluate(txn, scope, &key, command, now, work).await
        }
        DataCommand::Bloom(key, command) => {
            crate::bloom::evaluate(txn, scope, &key, command, now, work).await
        }
        DataCommand::Collection(key, command) => {
            crate::collections::evaluate(txn, scope, &key, command, now, work).await
        }
        DataCommand::Blocking(mut command) => command.evaluate(txn, now, work, false).await,
        DataCommand::Stream(key, command) => {
            crate::streams::evaluate(txn, scope, &key, command, now, work).await
        }
    }
}

async fn evaluate_key(
    txn: &Txn,
    scope: Scope,
    command: KeyCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    use KeyCommand::*;
    Ok(match command {
        DbSize { scan } => {
            live_keys(
                txn,
                now,
                work,
                if scan {
                    KeySample::Scan
                } else {
                    KeySample::Count
                },
            )
            .await?
        }
        RandomKey => live_keys(txn, now, work, KeySample::Random).await?,
        Namespace { request, reserved } => namespace(txn, scope, request, &reserved).await?,
        Flush { all } => {
            if all {
                let named = txn.namespaces().await?;
                for namespace in (0..16).chain(named.into_iter().map(|record| record.id)) {
                    let epoch = txn.rotate_epoch(namespace).await?;
                    if namespace == scope.namespace.0 {
                        txn.set_epoch(epoch);
                    }
                }
            } else {
                txn.set_epoch(txn.rotate_epoch(scope.namespace.0).await?);
            }
            Reply::Simple("OK")
        }
        Dump(key) => match txn.load_live(&key, now).await? {
            Some(root) => root.value.dump(txn, &key, now, work).await?,
            None => Reply::Bulk(None),
        },
        Restore {
            key,
            ttl,
            payload,
            replace,
            absolute,
        } => restore(txn, &key, ttl, payload, replace, absolute, now, work).await?,
        Relocate {
            source,
            destination,
            mode,
        } => {
            let namespace = match mode {
                Relocation::Copy {
                    database: Some(db), ..
                } => match numeric_target(scope, db) {
                    Ok(namespace) => namespace,
                    Err(reply) => return Ok(reply.into()),
                },
                _ => scope.namespace.0,
            };
            relocate(
                txn,
                scope,
                &source,
                Destination {
                    key: &destination,
                    namespace,
                },
                mode,
                now,
                work,
            )
            .await?
        }
        Move(key, db) => match numeric_target(scope, db) {
            Ok(namespace) => {
                relocate(
                    txn,
                    scope,
                    &key,
                    Destination {
                        key: &key,
                        namespace,
                    },
                    Relocation::Move,
                    now,
                    work,
                )
                .await?
            }
            Err(reply) => reply,
        },
        MoveX {
            key,
            token,
            default_password,
        } => {
            let Some(secret) = default_password else {
                return Ok(
                    Reply::error("ERR Forbidden to move key when requirepass is empty").into(),
                );
            };
            let namespace = if bool::from(secret.as_ref().ct_eq(&token)) {
                0
            } else if let Some(access) = authenticate_namespace(txn, &token).await? {
                access.namespace
            } else {
                return Ok(Reply::error("ERR Invalid password").into());
            };
            relocate(
                txn,
                scope,
                &key,
                Destination {
                    key: &key,
                    namespace,
                },
                Relocation::MoveX,
                now,
                work,
            )
            .await?
        }
        Del(keys) => {
            let mut count = 0;
            for key in keys {
                if let Some(root) = txn.load_live(&key, now).await? {
                    txn.replace_root(&key, Some(&root), None)?;
                    count += 1;
                }
            }
            Reply::Integer(count)
        }
        Exists(keys) => {
            let mut count = 0;
            for key in keys {
                count += i64::from(txn.load_live(&key, now).await?.is_some());
            }
            Reply::Integer(count)
        }
        Type(key) => Reply::Simple(
            txn.load_live(&key, now)
                .await?
                .map_or("none", |root| root.value.kind()),
        ),
        Ttl(key, millis) => Reply::Integer(match txn.load_live(&key, now).await? {
            None => -2,
            Some(Root { deadline: None, .. }) => -1,
            Some(Root {
                deadline: Some(deadline),
                ..
            }) => {
                let remaining = deadline - now;
                if millis {
                    remaining
                } else {
                    remaining / 1000 + i64::from(remaining % 1000 >= 500)
                }
            }
        }),
        ExpireTime(key) => absolute_deadline(txn, &key, now, false).await?,
        PexpireTime(key) => absolute_deadline(txn, &key, now, true).await?,
        Expire(key, expiration, options, name) => {
            expire(txn, key, expiration, options, name, now).await?
        }
        Persist(key) => {
            if let Some(root) = txn.load_live(&key, now).await?
                && root.deadline.is_some()
            {
                txn.change_deadline(&key, root, None)?;
                Reply::Integer(1)
            } else {
                Reply::Integer(0)
            }
        }
    }
    .into())
}

async fn namespace(
    txn: &Txn,
    scope: Scope,
    request: NamespaceCommand,
    reserved: &[Option<Bytes>; 2],
) -> Result<Reply, StorageError> {
    use NamespaceCommand::*;
    if matches!(request, Current) {
        return if scope.namespace.0 < 16 {
            Ok(Reply::bulk(DEFAULT_NAMESPACE_NAME))
        } else {
            let record = txn
                .namespace(scope.namespace.0)
                .await?
                .ok_or(StorageError::Format)?;
            Ok(Reply::bulk(record.name))
        };
    }
    let mut records = txn.namespaces().await?;
    Ok(match request {
        Current => unreachable!(),
        Get(name) if name == b"*".as_slice() => {
            records.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let mut values = Vec::with_capacity(2 * records.len() + 2);
            for record in records {
                values.push(Reply::bulk(record.name));
                values.push(Reply::bulk(record.token));
            }
            values.push(Reply::bulk(DEFAULT_NAMESPACE_NAME));
            values.push(Reply::bulk(Bytes::new()));
            Reply::Array(values)
        }
        Get(name) => Reply::Bulk(
            records
                .into_iter()
                .find(|record| record.name == name)
                .map(|record| record.token),
        ),
        Delete(name) => {
            let Some(record) = records.into_iter().find(|record| record.name == name) else {
                return Ok(Reply::error("ERR the namespace was not found"));
            };
            txn.delete_namespace(record.id).await?;
            Reply::Simple("OK")
        }
        Write { name, token, add } => {
            if reserved[0].is_none() {
                return Ok(Reply::error(
                    "ERR forbidden to add namespace when requirepass was empty",
                ));
            }
            if name == DEFAULT_NAMESPACE_NAME {
                return Ok(Reply::error("ERR forbidden to add the default namespace"));
            }
            if name == b"*".as_slice() || !(1..=NAMESPACE_NAME_LIMIT).contains(&name.len()) {
                return Ok(Reply::error("ERR invalid Kvslate namespace name"));
            }
            if !(1..=NAMESPACE_TOKEN_LIMIT).contains(&token.len())
                || reserved
                    .iter()
                    .flatten()
                    .any(|secret| bool::from(secret.as_ref().ct_eq(&token)))
            {
                return Ok(Reply::error(
                    "ERR invalid or reserved Kvslate namespace token",
                ));
            }
            let previous = records.iter().position(|record| record.name == name);
            if add && previous.is_some() {
                return Ok(Reply::error("ERR the namespace already exists"));
            }
            if records.iter().enumerate().any(|(index, record)| {
                Some(index) != previous && bool::from(record.token.as_ref().ct_eq(&token))
            }) {
                return Ok(Reply::error("ERR the token already exists"));
            }
            let record = if let Some(index) = previous {
                let mut record = records.swap_remove(index);
                if bool::from(record.token.as_ref().ct_eq(&token)) {
                    return Ok(Reply::Simple("OK"));
                }
                record.revision = record.revision.checked_add(1).ok_or(StorageError::Format)?;
                record.token = token;
                record
            } else {
                if records.len() == NAMESPACE_LIMIT {
                    return Ok(Reply::error("ERR Kvslate namespace limit"));
                }
                NamespaceRecord {
                    id: txn.allocate_epoch().await?,
                    revision: 1,
                    name,
                    token,
                }
            };
            txn.put_namespace(&record).await?;
            Reply::Simple("OK")
        }
    })
}

enum KeySample {
    Scan,
    Count,
    Random,
}

async fn live_keys(
    txn: &Txn,
    now: i64,
    work: &mut WorkBudget,
    sample: KeySample,
) -> Result<Reply, StorageError> {
    let mut rows = txn.scan_roots(None).await?;
    let random = RandomState::new();
    let mut selected = None;
    let mut count = 0;
    while let Some((key, _, value)) = rows.next().await? {
        if work.rows == 0 || key.len() + value.len() > work.temporary_bytes {
            return Ok(Reply::error(
                "ERR Kvslate keyspace scan exceeds its work limit",
            ));
        }
        work.rows -= 1;
        work.temporary_bytes -= key.len() + value.len();
        if Root::decode(value)?.is_live(now) {
            count += 1;
            if matches!(sample, KeySample::Random) && random.hash_one(count).is_multiple_of(count) {
                selected = Some(key);
            }
        }
    }
    Ok(match sample {
        KeySample::Scan => Reply::Simple("OK"),
        KeySample::Count => Reply::Integer(count as i64),
        KeySample::Random => Reply::Bulk(selected),
    })
}

fn numeric_target(scope: Scope, db: u64) -> Result<u64, Reply> {
    if scope.namespace.0 < 16 {
        Ok(db)
    } else if db == 0 {
        Ok(scope.namespace.0)
    } else {
        Err(Reply::error("ERR DB index is out of range"))
    }
}

struct Destination<'a> {
    key: &'a [u8],
    namespace: u64,
}

async fn relocate(
    txn: &Txn,
    scope: Scope,
    source: &[u8],
    destination: Destination<'_>,
    mode: Relocation,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Reply, StorageError> {
    let source_epoch = txn.epoch();
    let target_epoch = if destination.namespace == scope.namespace.0 {
        source_epoch
    } else {
        txn.resolve_epoch(destination.namespace).await?
    };
    let same = source_epoch == target_epoch && source == destination.key;
    let copying = matches!(mode, Relocation::Copy { .. });
    if same && matches!(mode, Relocation::Copy { .. } | Relocation::Move) {
        return Ok(Reply::error(
            "ERR source and destination objects are the same",
        ));
    }
    if same && matches!(mode, Relocation::MoveX) {
        return Ok(Reply::Integer(0));
    }
    let Some(root) = txn.load_live(source, now).await? else {
        return Ok(
            if matches!(mode, Relocation::Rename | Relocation::RenameNx) {
                Reply::error("ERR no such key")
            } else {
                Reply::Integer(0)
            },
        );
    };
    let success = if matches!(mode, Relocation::Rename) {
        Reply::Simple("OK")
    } else {
        Reply::Integer(1)
    };
    if same {
        return Ok(if matches!(mode, Relocation::RenameNx) {
            Reply::Integer(0)
        } else {
            success
        });
    }
    let previous = txn.get_root_at(target_epoch, destination.key).await?;
    if !matches!(
        mode,
        Relocation::Rename | Relocation::Copy { replace: true, .. }
    ) && previous
        .as_ref()
        .is_some_and(|previous| previous.is_live(now))
    {
        return Ok(Reply::Integer(0));
    }

    let value = match root
        .value
        .copy_to_new_generation(txn, source, destination.key, target_epoch, now, work)
        .await?
    {
        Ok(value) => value,
        Err(reply) => return Ok(reply),
    };
    let next = Root {
        deadline: root.deadline,
        value,
    };
    txn.replace_root_at(
        target_epoch,
        destination.key,
        previous.as_ref(),
        Some(&next),
    )?;
    if !copying {
        txn.replace_root(source, Some(&root), None)?;
    }
    Ok(success)
}

#[allow(clippy::too_many_arguments)]
async fn restore(
    txn: &Txn,
    key: &[u8],
    ttl: i64,
    payload: Bytes,
    replace: bool,
    absolute: bool,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    if !replace && previous.as_ref().is_some_and(|root| root.is_live(now)) {
        return Ok(Reply::error("BUSYKEY Target key name already exists."));
    }
    let deadline = match ttl {
        0 => None,
        1.. if absolute => Some(ttl),
        1.. => match now.checked_add(ttl) {
            Some(deadline) => Some(deadline),
            None => return Ok(invalid_expiry("restore")),
        },
        _ => return Ok(Reply::error("ERR Invalid TTL value, must be >= 0")),
    };
    let snapshot = match Value::restore(payload, key, work) {
        Ok(snapshot) => snapshot,
        Err(reply) => return Ok(reply),
    };
    if deadline.is_some_and(|deadline| deadline <= now) {
        if let Some(previous) = previous {
            txn.replace_root(key, Some(&previous), None)?;
        }
        return Ok(Reply::Simple("OK"));
    }
    let value = snapshot.install(txn, key).await?;
    txn.replace_root(key, previous.as_ref(), Some(&Root { deadline, value }))?;
    Ok(Reply::Simple("OK"))
}

const ROOT_MUTATIONS: u64 = 9;

type HookResult<T> = Result<Result<T, Reply>, StorageError>;

trait ValueHooks {
    async fn dump(
        &self,
        txn: &Txn,
        source: &[u8],
        now: i64,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError>;

    fn restore(payload: Bytes, key: &[u8], work: &WorkBudget) -> Result<ValueSnapshot, Reply>;

    async fn copy_to_new_generation(
        &self,
        txn: &Txn,
        source: &[u8],
        destination: &[u8],
        target_epoch: u64,
        now: i64,
        work: &mut WorkBudget,
    ) -> HookResult<Value>;
}

impl ValueHooks for Value {
    async fn dump(
        &self,
        txn: &Txn,
        source: &[u8],
        now: i64,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        if matches!(self, Value::Hash { deadlines, .. }
            if deadlines.last_key_value().is_some_and(|(deadline, _)| *deadline > now))
        {
            return Ok(Reply::error(
                "ERR Kvslate DUMP cannot encode live hash field deadlines",
            ));
        }
        match ValueSnapshot::read(self, txn, source, None, now, work).await? {
            Ok(snapshot) => portable::encode(snapshot, work),
            Err(reply) => Ok(reply),
        }
    }

    fn restore(payload: Bytes, key: &[u8], work: &WorkBudget) -> Result<ValueSnapshot, Reply> {
        portable::decode(payload, key, work)
    }

    async fn copy_to_new_generation(
        &self,
        txn: &Txn,
        source: &[u8],
        destination: &[u8],
        target_epoch: u64,
        now: i64,
        work: &mut WorkBudget,
    ) -> HookResult<Value> {
        let snapshot =
            match ValueSnapshot::read(self, txn, source, Some(destination), now, work).await? {
                Ok(snapshot) => snapshot,
                Err(reply) => return Ok(Err(reply)),
            };
        let source_epoch = txn.epoch();
        txn.set_epoch(target_epoch);
        let installed = snapshot.install(txn, destination).await;
        txn.set_epoch(source_epoch);
        Ok(Ok(installed?))
    }
}

struct ValueSnapshot {
    value: Value,
    rows: Vec<(Bytes, Bytes)>,
    field_deadlines: Vec<(Bytes, i64)>,
}

impl ValueSnapshot {
    async fn read(
        value: &Value,
        txn: &Txn,
        source: &[u8],
        destination: Option<&[u8]>,
        now: i64,
        work: &WorkBudget,
    ) -> HookResult<Self> {
        let (generation, count) = match value {
            Value::String(bytes)
            | Value::Json(bytes)
            | Value::TDigest(bytes)
            | Value::TimeSeries(bytes)
                if bytes.len() <= work.temporary_bytes =>
            {
                let value = if matches!(value, Value::TimeSeries(_)) {
                    Value::TimeSeries(crate::timeseries::detached(bytes.clone())?)
                } else {
                    value.clone()
                };
                return Ok(Ok(Self {
                    value,
                    rows: Vec::new(),
                    field_deadlines: Vec::new(),
                }));
            }
            Value::String(_) | Value::Json(_) | Value::TDigest(_) | Value::TimeSeries(_) => {
                return Ok(Err(value_work_limit()));
            }
            Value::Hash {
                generation, count, ..
            }
            | Value::Set { generation, count } => (*generation, *count),
            Value::SortedInt { generation, count } => (*generation, *count),
            Value::Bloom {
                generation,
                metadata,
            } if destination.is_some() => (*generation, u64::from(metadata.layers)),
            Value::List {
                generation,
                left,
                right,
            } => (*generation, (right - left + 1) as u64),
            Value::Zset { generation, count } => (*generation, count.saturating_mul(2)),
            Value::Stream(metadata) => (metadata.generation, metadata.count),
            #[allow(unreachable_patterns)] // Types added by other lanes require their own hooks.
            _ => return Ok(Err(unsupported_value(value))),
        };
        if count > work.rows as u64
            || destination.is_some() && count + ROOT_MUTATIONS > work.mutations as u64
        {
            return Ok(Err(value_work_limit()));
        }
        let mut scan = txn.scan_fields(source, generation).await?;
        let mut rows = Vec::with_capacity(count as usize);
        let timed = matches!(value, Value::Hash { deadlines, .. } if !deadlines.is_empty());
        let mut field_deadlines = Vec::new();
        let mut deadlines = HashDeadlines::new();
        let mut bytes = 0;
        let mut mutations = ROOT_MUTATIONS;
        let mut seen = 0;
        let stream = matches!(value, Value::Stream(_));
        while let Some((field, child)) = scan.next().await? {
            if stream && crate::streams::is_group_field(&field) {
                if destination.is_none() {
                    return Ok(Err(Reply::error(
                        "ERR Kvslate DUMP cannot encode stream consumer groups",
                    )));
                }
            } else {
                seen += 1;
                if seen > count {
                    return Err(StorageError::Format);
                }
            }
            if rows.len() == work.rows as usize {
                return Ok(Err(value_work_limit()));
            }
            let deadline = if timed {
                txn.hash_field_deadline(source, generation, &field).await?
            } else {
                None
            };
            if deadline.is_some_and(|deadline| deadline <= now) {
                continue;
            }
            let write_bytes = destination.map_or(0, |key| 32 + 2 * (key.len() + field.len()));
            bytes += field.len() + child.len() + write_bytes + 2 * std::mem::size_of::<Bytes>();
            mutations += 1;
            if let Some(deadline) = deadline {
                *deadlines.entry(deadline).or_default() += 1;
                field_deadlines.push((field.clone(), deadline));
                // Allow for two new index rows and the in-memory deadline entry.
                bytes += 2 * write_bytes + std::mem::size_of::<(Bytes, i64)>();
                mutations += 2;
            }
            if bytes > work.temporary_bytes
                || destination.is_some() && mutations > work.mutations as u64
            {
                return Ok(Err(value_work_limit()));
            }
            rows.push((field, child));
        }
        if seen != count {
            return Err(StorageError::Format);
        }
        let value = if timed {
            Value::Hash {
                generation,
                count: rows.len() as u64,
                deadlines,
            }
        } else {
            value.clone()
        };
        Ok(Ok(Self {
            value,
            rows,
            field_deadlines,
        }))
    }

    async fn install(self, txn: &Txn, key: &[u8]) -> Result<Value, StorageError> {
        if matches!(
            self.value,
            Value::String(_) | Value::Json(_) | Value::TDigest(_) | Value::TimeSeries(_)
        ) {
            return Ok(self.value);
        }
        let generation = txn.allocate_generation().await?;
        let value = match self.value {
            Value::Hash {
                count, deadlines, ..
            } => Value::Hash {
                generation,
                count,
                deadlines,
            },
            Value::Set { count, .. } => Value::Set { generation, count },
            Value::SortedInt { count, .. } => Value::SortedInt { generation, count },
            Value::Bloom { metadata, .. } => Value::Bloom {
                generation,
                metadata,
            },
            Value::List { left, right, .. } => Value::List {
                generation,
                left,
                right,
            },
            Value::Zset { count, .. } => Value::Zset { generation, count },
            Value::Stream(mut metadata) => {
                metadata.generation = generation;
                Value::Stream(metadata)
            }
            _ => return Err(StorageError::Format),
        };
        for (field, child) in self.rows {
            txn.put_field(key, generation, &field, child)?;
        }
        for (field, deadline) in self.field_deadlines {
            txn.change_hash_field_deadline(key, generation, &field, None, Some(deadline))?;
        }
        Ok(value)
    }
}

pub(crate) fn value_work_limit() -> Reply {
    Reply::error("ERR Kvslate value exceeds its relocation or serialization work limit")
}

fn unsupported_value(value: &Value) -> Reply {
    Reply::error(format!(
        "ERR Kvslate keyspace operation does not support {} values",
        value.kind()
    ))
}

async fn absolute_deadline(
    txn: &Txn,
    key: &[u8],
    now: i64,
    millis: bool,
) -> Result<Reply, StorageError> {
    Ok(Reply::Integer(match txn.load_live(key, now).await? {
        Some(Root {
            deadline: Some(deadline),
            ..
        }) if !millis => deadline / 1000 + i64::from(deadline % 1000 >= 500),
        Some(root) => root.deadline.unwrap_or(-1),
        None => -2,
    }))
}

pub(crate) fn reply_limit() -> Reply {
    Reply::error("ERR Kvslate response exceeds its size limit")
}

pub(crate) fn invalid_expiry(name: &str) -> Reply {
    Reply::error(format!("ERR invalid expire time in '{name}' command"))
}

async fn expire(
    txn: &Txn,
    key: Bytes,
    expiration: Expiration,
    options: ExpireOptions,
    name: &str,
    now: i64,
) -> Result<Reply, StorageError> {
    let Some(deadline) = expiration.deadline(now) else {
        return Ok(invalid_expiry(name));
    };
    let Some(root) = txn.load_live(&key, now).await? else {
        return Ok(Reply::Integer(0));
    };
    let old_deadline = root.deadline;
    if options.nx && old_deadline.is_some()
        || options.xx && old_deadline.is_none()
        || options.gt && old_deadline.is_none_or(|old| deadline <= old)
        || options.lt && old_deadline.is_some_and(|old| deadline >= old)
    {
        return Ok(Reply::Integer(0));
    }
    if deadline <= now {
        txn.replace_root(&key, Some(&root), None)?;
    } else {
        txn.change_deadline(&key, root, Some(deadline))?;
    }
    Ok(Reply::Integer(1))
}

pub(crate) mod portable {
    use std::collections::HashSet;
    use std::sync::LazyLock;

    use bytes::Bytes;

    use crate::collections::zsets::{decode_score, index as score_index, member_key};
    use crate::resp::{MAX_FRAME, Reply};
    use crate::storage::{StorageError, Value};

    use super::{ValueSnapshot, WorkBudget, reply_limit, value_work_limit};

    use crate::json::portable as json;
    use crate::streams::portable as stream;

    const OUTPUT_VERSION: u16 = 6;
    const REDIS_VERSION: u16 = 11;
    const HASH_FIELD_EXPIRY_RDB_VERSION: u16 = 12;
    // RDB module names KvslateTD and KvslateTS with encoding version 1.
    const TDIGEST_MODULE: u64 = 0x2afb_256a_d793_0c01;
    const TIMESERIES_MODULE: u64 = 0x2afb_256a_d793_4801;
    const MODULE_STRING: u8 = 5;
    const MODULE_END: u8 = 0;

    fn write_inline_module(out: &mut Vec<u8>, id: u64, value: &[u8]) {
        out.extend_from_slice(&[json::TAG, 0x81]);
        out.extend_from_slice(&id.to_be_bytes());
        out.push(MODULE_STRING);
        write_string(out, value);
        out.push(MODULE_END);
    }

    fn read_inline_module(reader: &mut Input) -> Result<Value, Reply> {
        // Inspect the module ID without consuming the JSON decoder's input.
        let id = Input {
            bytes: reader.bytes.clone(),
            expansion: reader.expansion,
        }
        .number()?;
        if !matches!(id, TDIGEST_MODULE | TIMESERIES_MODULE) {
            return json::decode(reader).map(Value::Json);
        }
        reader.number()?;
        if reader.number()? != u64::from(MODULE_STRING) {
            return Err(bad_data());
        }
        let data = reader.string()?;
        if reader.number()? != u64::from(MODULE_END) {
            return Err(bad_data());
        }
        reader.finish()?;
        if id == TDIGEST_MODULE {
            crate::tdigest::validate_portable(&data).map_err(|_| bad_data())?;
            Ok(Value::TDigest(data))
        } else {
            crate::timeseries::validate_portable(data.clone()).map_err(|_| bad_data())?;
            Ok(Value::TimeSeries(data))
        }
    }

    pub(super) fn encode(
        snapshot: ValueSnapshot,
        work: &WorkBudget,
    ) -> Result<Reply, StorageError> {
        let ValueSnapshot { value, rows, .. } = snapshot;
        let version = if matches!(
            value,
            Value::Stream(_) | Value::Json(_) | Value::TDigest(_) | Value::TimeSeries(_)
        ) {
            REDIS_VERSION
        } else {
            OUTPUT_VERSION
        };
        let mut out = Vec::new();
        match value {
            Value::String(value) => {
                out.push(0);
                write_string(&mut out, &value);
            }
            Value::List { .. } | Value::Set { .. } | Value::Hash { .. } => {
                let tag = match value {
                    Value::List { .. } => 1,
                    Value::Set { .. } => 2,
                    _ => 4,
                };
                out.push(tag);
                write_length(&mut out, rows.len());
                for (field, value) in rows {
                    match tag {
                        1 => write_string(&mut out, &value),
                        2 => write_string(&mut out, &field),
                        _ => {
                            write_string(&mut out, &field);
                            write_string(&mut out, &value);
                        }
                    }
                }
            }
            Value::Zset { count, .. } => {
                out.push(5);
                write_length(&mut out, count as usize);
                for (field, raw) in rows {
                    if let Some(member) = field.strip_prefix(b"m") {
                        write_string(&mut out, member);
                        out.extend_from_slice(&decode_score(&raw)?.to_le_bytes());
                    }
                }
            }
            Value::SortedInt { .. } => {
                out.push(2); // RDB set with decimal string members.
                write_length(&mut out, rows.len());
                for (field, value) in rows {
                    let id = crate::sortedint::decode_member(&field, &value)?;
                    write_string(&mut out, id.to_string().as_bytes());
                }
            }
            Value::Json(document) => json::encode(&mut out, &document),
            Value::TDigest(data) => write_inline_module(&mut out, TDIGEST_MODULE, &data),
            Value::TimeSeries(data) => write_inline_module(&mut out, TIMESERIES_MODULE, &data),
            Value::Stream(metadata) => stream::encode(&mut out, metadata, rows)?,
            #[allow(unreachable_patterns)]
            _ => return Ok(super::unsupported_value(&value)),
        }
        if out.len() + 26 > work.reply_bytes {
            return Ok(reply_limit());
        }
        out.extend_from_slice(&version.to_le_bytes());
        out.extend_from_slice(&checksum(&out).to_le_bytes());
        Ok(Reply::bulk(out))
    }

    pub(super) fn decode(
        data: Bytes,
        key: &[u8],
        work: &WorkBudget,
    ) -> Result<ValueSnapshot, Reply> {
        let footer = data
            .len()
            .checked_sub(10)
            .filter(|index| *index > 0)
            .ok_or_else(bad_checksum)?;
        let version = u16::from_le_bytes(data[footer..footer + 2].try_into().unwrap());
        let sum = u64::from_le_bytes(data[footer + 2..].try_into().unwrap());
        // Redis 7.4 uses separate RDB types for hashes with field deadlines.
        let timed_hash = version == HASH_FIELD_EXPIRY_RDB_VERSION && matches!(data[0], 22..=25);
        if !(matches!(version, OUTPUT_VERSION..=REDIS_VERSION) || timed_hash)
            || sum != checksum(&data[..footer + 2])
        {
            return Err(bad_checksum());
        }
        if timed_hash {
            return Err(Reply::error(
                "ERR Kvslate RESTORE cannot decode hash field deadlines",
            ));
        }
        let mut reader = Input {
            bytes: data.slice(..footer),
            expansion: work.temporary_bytes,
        };
        let tag = reader.byte()?;
        if matches!(tag, 0 | json::TAG) {
            let value = if tag == 0 {
                let value = reader.string()?;
                reader.finish()?;
                Value::String(value)
            } else {
                read_inline_module(&mut reader)?
            };
            return Ok(ValueSnapshot {
                value,
                rows: Vec::new(),
                field_deadlines: Vec::new(),
            });
        }
        let mut rows = Vec::new();
        let max_rows = work.rows.min(work.mutations - super::ROOT_MUTATIONS as i64) as usize;
        if matches!(tag, 15 | 19 | stream::TAG) {
            let (metadata, rows) =
                stream::decode(tag, &mut reader, max_rows, work.temporary_bytes, key)?;
            return Ok(ValueSnapshot {
                value: Value::Stream(metadata),
                rows,
                field_deadlines: Vec::new(),
            });
        }
        let mut items = Vec::new();
        match tag {
            1 | 2 | 4 => {
                let count = reader.count(max_rows)?;
                for _ in 0..count {
                    items.push(reader.string()?);
                    if tag == 4 {
                        items.push(reader.string()?);
                    }
                }
            }
            3 | 5 => {
                let count = reader.count(max_rows / 2)?;
                let mut seen = HashSet::new();
                for _ in 0..count {
                    let member = reader.string()?;
                    let score = if tag == 5 {
                        f64::from_le_bytes(reader.array()?)
                    } else {
                        match reader.byte()? {
                            254 => f64::INFINITY,
                            255 => f64::NEG_INFINITY,
                            size @ 0..=252 => parse_score(&reader.take(size as usize)?)?,
                            _ => return Err(bad_data()),
                        }
                    };
                    push_score(&mut rows, &mut seen, member, score)?;
                }
            }
            10..=13 | 16 | 17 | 20 => {
                let packed = reader.string()?;
                match tag {
                    11 => intset(packed, &mut items, max_rows)?,
                    10 | 12 | 13 => ziplist(packed, &mut items, max_rows)?,
                    _ => listpack(packed, &mut items, max_rows)?,
                }
            }
            14 | 18 => {
                let nodes = reader.count(max_rows)?;
                for _ in 0..nodes {
                    let container = if tag == 18 { reader.length()? } else { 2 };
                    let packed = reader.string()?;
                    match (tag, container) {
                        (18, 1) => push_item(&mut items, packed, max_rows)?,
                        (18, 2) => listpack(packed, &mut items, max_rows)?,
                        (14, 2) => ziplist(packed, &mut items, max_rows)?,
                        _ => return Err(bad_data()),
                    }
                }
            }
            _ => return Err(Reply::error("ERR unsupported Kvslate DUMP payload type")),
        }
        reader.finish()?;

        let value = match tag {
            1 | 10 | 14 | 18 => {
                for (position, item) in items.into_iter().enumerate() {
                    let encoded = ((position as u64) ^ (1 << 63)).to_be_bytes();
                    rows.push((encoded.to_vec().into(), item));
                }
                Value::List {
                    generation: 0,
                    left: 0,
                    right: rows.len() as i64 - 1,
                }
            }
            2 | 11 | 20 => {
                let mut seen = HashSet::new();
                for member in items {
                    if !seen.insert(member.clone()) {
                        return Err(bad_data());
                    }
                    rows.push((member, Bytes::new()));
                }
                Value::Set {
                    generation: 0,
                    count: rows.len() as u64,
                }
            }
            4 | 13 | 16 => {
                let mut pairs = items.into_iter();
                let mut seen = HashSet::new();
                while let Some(field) = pairs.next() {
                    let value = pairs.next().ok_or_else(bad_data)?;
                    if !seen.insert(field.clone()) {
                        return Err(bad_data());
                    }
                    rows.push((field, value));
                }
                Value::Hash {
                    generation: 0,
                    count: rows.len() as u64,
                    deadlines: Default::default(),
                }
            }
            3 | 5 | 12 | 17 => {
                let mut pairs = items.into_iter();
                let mut seen = HashSet::new();
                while let Some(member) = pairs.next() {
                    let score = parse_score(&pairs.next().ok_or_else(bad_data)?)?;
                    push_score(&mut rows, &mut seen, member, score)?;
                }
                Value::Zset {
                    generation: 0,
                    count: (rows.len() / 2) as u64,
                }
            }
            _ => unreachable!(),
        };
        if rows.is_empty() {
            return Err(bad_data());
        }
        let bytes = rows
            .iter()
            .map(|(field, value)| 96 + 2 * key.len() + 3 * field.len() + value.len())
            .sum::<usize>();
        if rows.len() > max_rows || bytes > work.temporary_bytes {
            return Err(value_work_limit());
        }
        Ok(ValueSnapshot {
            value,
            rows,
            field_deadlines: Vec::new(),
        })
    }

    fn parse_score(raw: &[u8]) -> Result<f64, Reply> {
        std::str::from_utf8(raw)
            .ok()
            .and_then(|raw| raw.parse().ok())
            .filter(|score: &f64| !score.is_nan())
            .ok_or_else(bad_data)
    }

    fn push_score(
        rows: &mut Vec<(Bytes, Bytes)>,
        seen: &mut HashSet<Bytes>,
        member: Bytes,
        score: f64,
    ) -> Result<(), Reply> {
        if score.is_nan() || !seen.insert(member.clone()) {
            return Err(bad_data());
        }
        let score = if score == 0.0 { 0.0 } else { score };
        rows.push((
            member_key(&member).into(),
            score.to_be_bytes().to_vec().into(),
        ));
        rows.push((score_index(score, &member).into(), Bytes::new()));
        Ok(())
    }

    pub(crate) fn write_string(out: &mut Vec<u8>, value: &[u8]) {
        write_length(out, value.len());
        out.extend_from_slice(value);
    }

    pub(crate) fn write_length(out: &mut Vec<u8>, length: usize) {
        match length {
            0..=63 => out.push(length as u8),
            64..=16383 => out.extend_from_slice(&(0x4000 | length as u16).to_be_bytes()),
            _ => {
                out.push(0x80);
                out.extend_from_slice(&(length as u32).to_be_bytes());
            }
        }
    }

    fn bad_checksum() -> Reply {
        Reply::error("ERR DUMP payload version or checksum are wrong")
    }

    pub(crate) fn bad_data() -> Reply {
        Reply::error("ERR Bad data format")
    }

    pub(crate) fn checksum(data: &[u8]) -> u64 {
        const POLYNOMIAL: u64 = 0x95ac9329ac4bc9b5;
        static TABLE: LazyLock<[u64; 256]> = LazyLock::new(|| {
            std::array::from_fn(|i| {
                let mut crc = i as u64;
                for _ in 0..8 {
                    crc = if crc & 1 == 0 {
                        crc >> 1
                    } else {
                        crc >> 1 ^ POLYNOMIAL
                    };
                }
                crc
            })
        });
        data.iter().fold(0, |crc, byte| {
            crc >> 8 ^ TABLE[((crc as u8) ^ byte) as usize]
        })
    }

    pub(crate) struct Input {
        bytes: Bytes,
        expansion: usize,
    }

    impl Input {
        pub(crate) fn new(bytes: Bytes, expansion: usize) -> Self {
            Self { bytes, expansion }
        }

        pub(crate) fn is_empty(&self) -> bool {
            self.bytes.is_empty()
        }

        fn take(&mut self, length: usize) -> Result<Bytes, Reply> {
            if length > self.bytes.len() {
                return Err(bad_data());
            }
            Ok(self.bytes.split_to(length))
        }

        fn array<const N: usize>(&mut self) -> Result<[u8; N], Reply> {
            Ok(self.take(N)?.as_ref().try_into().unwrap())
        }

        pub(crate) fn byte(&mut self) -> Result<u8, Reply> {
            Ok(self.array::<1>()?[0])
        }

        pub(crate) fn finish(&self) -> Result<(), Reply> {
            if self.bytes.is_empty() {
                Ok(())
            } else {
                Err(bad_data())
            }
        }

        fn length(&mut self) -> Result<usize, Reply> {
            let first = self.byte()?;
            self.length_with(first)
        }

        fn length_with(&mut self, first: u8) -> Result<usize, Reply> {
            usize::try_from(self.number_with(first)?).map_err(|_| bad_data())
        }

        pub(crate) fn number(&mut self) -> Result<u64, Reply> {
            let first = self.byte()?;
            self.number_with(first)
        }

        fn number_with(&mut self, first: u8) -> Result<u64, Reply> {
            Ok(match first {
                0..=63 => u64::from(first),
                64..=127 => u64::from(u16::from_be_bytes([first & 63, self.byte()?])),
                128 => u64::from(u32::from_be_bytes(self.array()?)),
                129 => u64::from_be_bytes(self.array()?),
                _ => return Err(bad_data()),
            })
        }

        pub(crate) fn count(&mut self, max: usize) -> Result<usize, Reply> {
            let count = self.length()?;
            if count > max {
                Err(value_work_limit())
            } else {
                Ok(count)
            }
        }

        fn charge(&mut self, length: usize) -> Result<(), Reply> {
            self.expansion = self
                .expansion
                .checked_sub(length)
                .ok_or_else(value_work_limit)?;
            if length > MAX_FRAME {
                Err(value_work_limit())
            } else {
                Ok(())
            }
        }

        pub(crate) fn string(&mut self) -> Result<Bytes, Reply> {
            let first = self.byte()?;
            let result = match first {
                0xc0 => integer(i64::from(i8::from_le_bytes(self.array()?))),
                0xc1 => integer(i64::from(i16::from_le_bytes(self.array()?))),
                0xc2 => integer(i64::from(i32::from_le_bytes(self.array()?))),
                0xc3 => {
                    let compressed = self.length()?;
                    let expanded = self.length()?;
                    self.charge(expanded)?;
                    return expand_lzf(self.take(compressed)?, expanded);
                }
                _ => {
                    let length = self.length_with(first)?;
                    self.take(length)?
                }
            };
            self.charge(result.len())?;
            Ok(result)
        }

        fn signed(&mut self, width: usize) -> Result<i64, Reply> {
            let encoded = self.take(width)?;
            let fill = if encoded[width - 1] & 128 == 0 {
                0
            } else {
                255
            };
            let mut full = [fill; 8];
            full[..width].copy_from_slice(&encoded);
            Ok(i64::from_le_bytes(full))
        }
    }

    fn integer(value: i64) -> Bytes {
        value.to_string().into()
    }

    fn push_item(items: &mut Vec<Bytes>, item: Bytes, limit: usize) -> Result<(), Reply> {
        if items.len() >= limit {
            return Err(value_work_limit());
        }
        items.push(item);
        Ok(())
    }

    fn intset(data: Bytes, items: &mut Vec<Bytes>, limit: usize) -> Result<(), Reply> {
        let mut input = Input {
            bytes: data,
            expansion: 0,
        };
        let width = u32::from_le_bytes(input.array()?) as usize;
        if !matches!(width, 2 | 4 | 8) {
            return Err(bad_data());
        }
        let count = u32::from_le_bytes(input.array()?) as usize;
        if count > limit {
            return Err(value_work_limit());
        }
        for _ in 0..count {
            items.push(integer(input.signed(width)?));
        }
        input.finish()
    }

    pub(crate) fn listpack(data: Bytes, items: &mut Vec<Bytes>, limit: usize) -> Result<(), Reply> {
        let size = data.len();
        let mut input = Input {
            bytes: data,
            expansion: 0,
        };
        if u32::from_le_bytes(input.array()?) as usize != size {
            return Err(bad_data());
        }
        let expected = u16::from_le_bytes(input.array()?);
        let start = items.len();
        loop {
            let left = input.bytes.len();
            let value = match input.byte()? {
                flag @ 0..=127 => integer(i64::from(flag)),
                flag @ 128..=191 => input.take((flag & 63) as usize)?,
                flag @ 192..=223 => {
                    let number = i16::from_be_bytes([flag & 31, input.byte()?]);
                    integer(i64::from((number << 3) >> 3))
                }
                flag @ 224..=239 => {
                    let count = u16::from_be_bytes([flag & 15, input.byte()?]);
                    input.take(count as usize)?
                }
                240 => {
                    let count = u32::from_le_bytes(input.array()?);
                    input.take(count as usize)?
                }
                241 => integer(input.signed(2)?),
                242 => integer(input.signed(3)?),
                243 => integer(input.signed(4)?),
                244 => integer(input.signed(8)?),
                255 => break,
                _ => return Err(bad_data()),
            };
            let length = left - input.bytes.len();
            let width = match length {
                0..=127 => 1,
                128..=16382 => 2,
                _ => 3,
            };
            for i in (0..width).rev() {
                let part = ((length >> (i * 7)) & 127) as u8;
                if input.byte()? != (if i == width - 1 { part } else { part | 128 }) {
                    return Err(bad_data());
                }
            }
            push_item(items, value, limit)?;
        }
        if expected != u16::MAX && items.len() - start != usize::from(expected) {
            return Err(bad_data());
        }
        input.finish()
    }

    fn ziplist(data: Bytes, items: &mut Vec<Bytes>, limit: usize) -> Result<(), Reply> {
        let size = data.len();
        let mut input = Input {
            bytes: data,
            expansion: 0,
        };
        if u32::from_le_bytes(input.array()?) as usize != size {
            return Err(bad_data());
        }
        let tail = u32::from_le_bytes(input.array()?) as usize;
        let expected = u16::from_le_bytes(input.array()?);
        let start = items.len();
        let mut previous_len = 0;
        let mut previous_start = 10;
        loop {
            let left = input.bytes.len();
            let encoded_previous = match input.byte()? {
                254 => u32::from_le_bytes(input.array()?) as usize,
                255 => break,
                count => count as usize,
            };
            if encoded_previous != previous_len {
                return Err(bad_data());
            }
            let value = match input.byte()? {
                flag @ 0..=63 => input.take(flag as usize)?,
                flag @ 64..=127 => {
                    let len = u16::from_be_bytes([flag & 63, input.byte()?]);
                    input.take(len as usize)?
                }
                128 => {
                    let len = u32::from_be_bytes(input.array()?);
                    input.take(len as usize)?
                }
                192 => integer(input.signed(2)?),
                208 => integer(input.signed(4)?),
                224 => integer(input.signed(8)?),
                240 => integer(input.signed(3)?),
                flag @ 241..=253 => integer(i64::from(flag - 241)),
                254 => integer(input.signed(1)?),
                _ => return Err(bad_data()),
            };
            push_item(items, value, limit)?;
            previous_start = size - left;
            previous_len = left - input.bytes.len();
        }
        if tail != previous_start
            || expected != u16::MAX && items.len() - start != usize::from(expected)
        {
            return Err(bad_data());
        }
        input.finish()
    }

    fn expand_lzf(compressed: Bytes, length: usize) -> Result<Bytes, Reply> {
        let mut input = Input {
            bytes: compressed,
            expansion: 0,
        };
        let mut out = Vec::with_capacity(length);
        while !input.bytes.is_empty() {
            let control = input.byte()?;
            if control < 32 {
                let literal = usize::from(control) + 1;
                if out.len() + literal > length {
                    return Err(bad_data());
                }
                out.extend_from_slice(&input.take(literal)?);
            } else {
                let mut count = usize::from(control >> 5);
                if count == 7 {
                    count += usize::from(input.byte()?);
                }
                count += 2;
                let distance = 1 + (usize::from(control & 31) << 8) + usize::from(input.byte()?);
                let start = out.len().checked_sub(distance).ok_or_else(bad_data)?;
                if out.len() + count > length {
                    return Err(bad_data());
                }
                for offset in 0..count {
                    out.push(out[start + offset]);
                }
            }
        }
        if out.len() != length {
            return Err(bad_data());
        }
        Ok(out.into())
    }
}
