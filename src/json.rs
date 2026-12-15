mod array;
mod diagnostics;
mod multi;
mod object;
mod path;
pub(crate) mod portable;
mod scalar;
mod text;

use std::cmp::Ordering;

use bytes::Bytes;
use serde_json::{Map, Number, Value};

use crate::command::json::JsonCommand;
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::{MAX_FRAME, Reply};
use crate::storage::{Root, StorageError, Txn, Value as Stored};

use self::path::{Insertion, Location, Part, Path, at_mut};
use self::text::{Format, Writer, parse};

const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 4096;
const NULL: Reply = Reply::Bulk(None);
const OK: Reply = Reply::Simple("OK");

type JsonResult<T> = Result<T, Reply>;

fn invalid(message: impl std::fmt::Display) -> Reply {
    Reply::error(format!("ERR Invalid argument: {message}"))
}

fn limit() -> Reply {
    Reply::error("ERR Kvslate JSON exceeds its work limit")
}

struct Work {
    visits: i64,
    bytes: usize,
    mutations: i64,
    reply: usize,
}

impl Work {
    fn new(budget: &WorkBudget) -> Self {
        Self {
            // Each matched node can require a selector, an edge and a result visit.
            visits: budget.rows * 4,
            bytes: budget.temporary_bytes,
            mutations: budget.mutations,
            reply: budget.reply_bytes,
        }
    }

    fn visit(&mut self) -> JsonResult<()> {
        self.visits = self
            .visits
            .checked_sub(1)
            .filter(|n| *n >= 0)
            .ok_or_else(limit)?;
        Ok(())
    }

    fn allocate(&mut self, bytes: usize) -> JsonResult<()> {
        self.bytes = self.bytes.checked_sub(bytes).ok_or_else(limit)?;
        Ok(())
    }

    fn mutate(&mut self, count: usize) -> JsonResult<()> {
        self.mutations = self
            .mutations
            .checked_sub(count as i64)
            .filter(|n| *n >= 0)
            .ok_or_else(limit)?;
        Ok(())
    }

    fn reply(&mut self, bytes: usize) -> JsonResult<()> {
        self.reply = self.reply.checked_sub(bytes).ok_or_else(reply_limit)?;
        Ok(())
    }
}

fn compare_scalars(left: &Value, right: &Value, work: &mut Work) -> JsonResult<Option<Ordering>> {
    Ok(match (left, right) {
        (Value::Number(a), Value::Number(b)) => match (integer(a), integer(b)) {
            (Some(a), Some(b)) => Some(a.cmp(&b)),
            _ => a.as_f64().partial_cmp(&b.as_f64()),
        },
        (Value::String(a), Value::String(b)) => {
            work.allocate(a.len().min(b.len()))?;
            Some(a.cmp(b))
        }
        (Value::Bool(a), Value::Bool(b)) => Some(a.cmp(b)),
        (Value::Null, Value::Null) => Some(Ordering::Equal),
        _ => None,
    })
}

fn integer(value: &Number) -> Option<i128> {
    value
        .as_u64()
        .map(i128::from)
        .or_else(|| value.as_i64().map(i128::from))
}

fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(n) if !n.is_f64() => "integer",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

struct Document {
    root: Option<Root>,
    value: Option<Value>,
}

impl Document {
    async fn load(
        txn: &Txn,
        key: &[u8],
        now: i64,
        work: &mut Work,
    ) -> Result<Result<Self, Reply>, StorageError> {
        let root = txn.get_root(key).await?;
        let value = match root.as_ref().filter(|root| root.is_live(now)) {
            Some(Root {
                value: Stored::Json(bytes),
                ..
            }) => {
                if let Err(reply) = work.allocate(bytes.len()) {
                    return Ok(Err(reply));
                }
                Some(parse(bytes).map_err(|_| StorageError::Format)?)
            }
            Some(_) => {
                let Reply::Error(message) = wrong_type() else {
                    unreachable!()
                };
                return Ok(Err(invalid(message)));
            }
            None => None,
        };
        Ok(Ok(Self { root, value }))
    }

    fn replacement(&self, now: i64) -> JsonResult<Root> {
        let value = self
            .value
            .as_ref()
            .expect("JSON mutation installs a document");
        let encoded = text::store(value)?;
        let deadline = self
            .root
            .as_ref()
            .filter(|root| root.is_live(now))
            .and_then(|root| root.deadline);
        Ok(Root {
            deadline,
            value: Stored::Json(encoded),
        })
    }

    fn write(&self, txn: &Txn, key: &[u8], now: i64, reply: Reply) -> Result<Reply, StorageError> {
        match self.replacement(now) {
            Ok(next) => {
                txn.replace_root(key, self.root.as_ref(), Some(&next))?;
                Ok(reply)
            }
            Err(error) => Ok(error),
        }
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    command: JsonCommand,
    now: i64,
    budget: &WorkBudget,
) -> Result<Effects, StorageError> {
    Ok(evaluate_command(txn, command, now, &mut Work::new(budget))
        .await?
        .into())
}

async fn evaluate_command(
    txn: &Txn,
    command: JsonCommand,
    now: i64,
    work: &mut Work,
) -> Result<Reply, StorageError> {
    use JsonCommand::*;
    let key = match &command {
        Set(key, ..)
        | Get(key, ..)
        | Del(key, ..)
        | Type(key, ..)
        | Scalar(key, ..)
        | Array(key, ..)
        | Object(key, ..)
        | Merge(key, ..)
        | Diagnostic(key, ..) => key.clone(),
        Mget(keys, path) => return multi::mget(txn, keys, path, now, work).await,
        Mset(items) => return multi::mset(txn, items, now, work).await,
    };
    // Formatting options are checked even when the key is missing.
    let get = if let Get(_, args) = &command {
        match Format::options(args) {
            Ok(options) => Some(options),
            Err(error) => return Ok(error),
        }
    } else {
        None
    };
    let number = if let Scalar(_, _, operation) = &command {
        match scalar::operand(operation) {
            Ok(number) => number,
            Err(error) => return Ok(error),
        }
    } else {
        None
    };
    let mut doc = match Document::load(txn, &key, now, work).await? {
        Ok(doc) => doc,
        Err(error) => return Ok(error),
    };
    match command {
        Set(_, path, value) => match set(&mut doc.value, &path, &value, work) {
            Ok(()) => doc.write(txn, &key, now, OK),
            Err(error) => Ok(error),
        },
        Get(..) => {
            let Some(value) = doc.value else {
                return Ok(NULL);
            };
            let (format, paths) = get.unwrap();
            Ok(get_reply(&value, paths, format, work).unwrap_or_else(|error| error))
        }
        Type(_, path) => {
            let Some(value) = doc.value else {
                return Ok(NULL);
            };
            let reply = Path::parse(&path).and_then(|p| {
                let reply = Reply::Array(
                    p.select(&value, work)?
                        .into_iter()
                        .map(|(_, v)| Reply::bulk(kind(v)))
                        .collect(),
                );
                work.reply(reply.encoded_upper_bound())?;
                Ok(reply)
            });
            Ok(reply.unwrap_or_else(|error| error))
        }
        Mget(..) | Mset(..) => unreachable!(),
        Diagnostic(_, diagnostic) => Ok(diagnostics::inspect(doc.value.as_ref(), diagnostic, work)
            .unwrap_or_else(|error| error)),
        Merge(_, path, value) => match multi::merge(&mut doc.value, &path, &value, work) {
            Ok(true) => doc.write(txn, &key, now, OK),
            Ok(false) => Ok(NULL),
            Err(error) => Ok(error),
        },
        Object(_, path, operation) => match object::apply(&mut doc.value, &path, operation, work) {
            Ok((reply, true)) => doc.write(txn, &key, now, reply),
            Ok((reply, false)) | Err(reply) => Ok(reply),
        },
        Array(_, path, operation) => match array::apply(&mut doc.value, &path, operation, work) {
            Ok((reply, true)) => doc.write(txn, &key, now, reply),
            Ok((reply, false)) | Err(reply) => Ok(reply),
        },
        Scalar(_, path, operation) => {
            match scalar::apply(&mut doc.value, &path, operation, number, work) {
                Ok((reply, true)) => doc.write(txn, &key, now, reply),
                Ok((reply, false)) | Err(reply) => Ok(reply),
            }
        }
        Del(_, path) => {
            let Some(value) = &mut doc.value else {
                return Ok(Reply::Integer(0));
            };
            if path.as_ref() == b"$" {
                txn.replace_root(&key, doc.root.as_ref(), None)?;
                return Ok(Reply::Integer(1));
            }
            match delete(value, &path, work) {
                Ok(count) if count > 0 => doc.write(txn, &key, now, Reply::Integer(count)),
                Ok(_) => Ok(Reply::Integer(0)),
                Err(error) => Ok(error),
            }
        }
    }
}

fn set(doc: &mut Option<Value>, path: &[u8], bytes: &[u8], work: &mut Work) -> JsonResult<()> {
    if doc.is_none() && path != b"$" {
        return Err(invalid("new objects must be created at the root"));
    }
    let next = parse(bytes)?;
    if path == b"$" {
        *doc = Some(next);
        return Ok(());
    }
    let value = doc.as_mut().unwrap();
    let path = Path::parse(path)?;
    let locations = edit_locations(value, &path, work)?;
    if locations.is_empty() {
        let steps = path
            .insertion()
            .ok_or_else(|| invalid("JSONPath cannot create a field"))?;
        insert(value, &steps, next);
    } else {
        let additional_nodes = text::nodes(&next) - 1;
        for location in locations {
            work.mutate(additional_nodes)?;
            work.allocate(bytes.len())?;
            if let Some(slot) = at_mut(value, &location) {
                *slot = next.clone();
            }
        }
    }
    Ok(())
}

fn insert(value: &mut Value, steps: &[Insertion<'_>], next: Value) {
    let Some((step, tail)) = steps.split_first() else {
        *value = next;
        return;
    };
    match step {
        Insertion::Key(key) => {
            if let Some(fields) = value.as_object_mut() {
                let child = fields
                    .entry(*key)
                    .or_insert_with(|| Value::Object(Map::new()));
                insert(child, tail, next);
            }
        }
        Insertion::Index(index) => {
            if let Some(items) = value.as_array_mut()
                && let Some(index) = path::index(*index, items.len())
            {
                insert(&mut items[index], tail, next);
            }
        }
    }
}

fn edit_locations(value: &Value, path: &Path, work: &mut Work) -> JsonResult<Vec<Location>> {
    locations(value, path, true, work)
}

fn locations(
    value: &Value,
    path: &Path,
    reverse: bool,
    work: &mut Work,
) -> JsonResult<Vec<Location>> {
    let mut locations: Vec<_> = path
        .select(value, work)?
        .into_iter()
        .map(|(loc, _)| loc)
        .collect();
    if reverse {
        locations.sort_unstable_by(|left, right| right.cmp(left));
    } else {
        locations.sort_unstable();
    }
    locations.dedup();
    work.mutate(locations.len())?;
    Ok(locations)
}

fn delete(value: &mut Value, path: &[u8], work: &mut Work) -> JsonResult<i64> {
    let locations = edit_locations(value, &Path::parse(path)?, work)?;
    let mut removed = 0;
    for location in locations {
        let Some((part, parent)) = location.split_last() else {
            continue;
        };
        if let Some(value) = at_mut(value, parent) {
            match (value, part) {
                (Value::Array(array), Part::Index(index)) => {
                    array.remove(*index);
                    removed += 1;
                }
                (Value::Object(map), Part::Key(key)) => {
                    removed += i64::from(map.remove(key).is_some());
                }
                _ => {}
            }
        }
    }
    Ok(removed)
}

fn get_reply(
    value: &Value,
    paths: &[Bytes],
    format: Format<'_>,
    work: &mut Work,
) -> JsonResult<Reply> {
    let mut writer = Writer::new(format, work.reply.saturating_sub(16));
    match paths {
        [] => writer.value(value, 0)?,
        [path] => write_matches(&mut writer, value, path, 0, work)?,
        paths => {
            // Resolve each path before deduplication so an invalid expression still fails.
            let mut entries = std::collections::BTreeMap::new();
            for path in paths {
                let selected = Path::parse(path)?.select(value, work)?;
                entries.insert(std::str::from_utf8(path).unwrap(), selected);
            }
            writer.push(b"{")?;
            for (index, (path, selected)) in entries.into_iter().enumerate() {
                writer.item(index, 1)?;
                writer.string(path)?;
                writer.colon()?;
                writer.array(selected.into_iter().map(|(_, v)| v), 1)?;
            }
            writer.close(b"}", true, 0)?;
        }
    }
    Ok(Reply::bulk(writer.finish()))
}

fn write_matches(
    writer: &mut Writer<'_>,
    value: &Value,
    path: &[u8],
    depth: usize,
    work: &mut Work,
) -> JsonResult<()> {
    let selected = Path::parse(path)?.select(value, work)?;
    writer.array(selected.into_iter().map(|(_, value)| value), depth)
}
