use std::collections::{BTreeMap, btree_map::Entry};

use bytes::Bytes;
use serde_json::Value;

use crate::resp::Reply;
use crate::storage::{StorageError, Txn, Value as Stored};

use super::{
    Document, Format, JsonResult, NULL, OK, Path, Work, Writer, at_mut, edit_locations, insert,
    invalid, limit, parse, set,
};

pub(super) async fn mget(
    txn: &Txn,
    keys: &[Bytes],
    path: &[u8],
    now: i64,
    work: &mut Work,
) -> Result<Reply, StorageError> {
    let path = match Path::parse(path) {
        Ok(path) => path,
        Err(error) if error == limit() => return Ok(error),
        Err(_) => return Ok(Reply::Array(keys.iter().map(|_| NULL).collect())),
    };
    async fn get(
        txn: &Txn,
        key: &[u8],
        path: &Path,
        now: i64,
        work: &mut Work,
    ) -> Result<JsonResult<Reply>, StorageError> {
        let Some(root) = txn.load_live(key, now).await? else {
            return Ok(Ok(NULL));
        };
        let Stored::Json(data) = root.value else {
            return Ok(Ok(NULL));
        };
        if let Err(error) = work.allocate(data.len()) {
            return Ok(Err(error));
        }
        let value = parse(&data).map_err(|_| StorageError::Format)?;
        let rendered = (|| {
            let selected = path.select(&value, work)?;
            let mut writer = Writer::new(Format::default(), work.reply.saturating_sub(16));
            writer.array(selected.into_iter().map(|(_, value)| value), 0)?;
            Ok(Reply::bulk(writer.finish()))
        })();
        Ok(rendered)
    }

    let mut replies = Vec::with_capacity(keys.len());
    if let Err(error) = work.reply(16) {
        return Ok(error);
    }
    for key in keys {
        match get(txn, key, &path, now, work).await? {
            Ok(reply) => {
                if let Err(error) = work.reply(reply.encoded_upper_bound()) {
                    return Ok(error);
                }
                replies.push(reply);
            }
            Err(error) => return Ok(error),
        }
    }
    Ok(Reply::Array(replies))
}

pub(super) async fn mset(
    txn: &Txn,
    items: &[(Bytes, Bytes, Bytes)],
    now: i64,
    work: &mut Work,
) -> Result<Reply, StorageError> {
    let mut docs = BTreeMap::new();
    for (key, path, payload) in items {
        if let Err(error) = work.mutate(1).and_then(|()| work.allocate(payload.len())) {
            return Ok(error);
        }
        let doc = match docs.entry(key.clone()) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => match Document::load(txn, entry.key(), now, work).await? {
                Ok(doc) => entry.insert(doc),
                Err(error) => return Ok(error),
            },
        };
        if let Err(error) = set(&mut doc.value, path, payload, work) {
            return Ok(error);
        }
    }
    // Resolve all paths, size checks and fresh roots before staging any writes.
    let encoded = docs
        .into_iter()
        .map(|(key, doc)| {
            let next = doc.replacement(now)?;
            Ok((key, doc.root, next))
        })
        .collect::<JsonResult<Vec<_>>>();
    match encoded {
        Ok(encoded) => {
            for (key, previous, next) in encoded {
                txn.replace_root(&key, previous.as_ref(), Some(&next))?;
            }
            Ok(OK)
        }
        Err(error) => Ok(error),
    }
}

pub(super) fn merge(
    document: &mut Option<Value>,
    path: &[u8],
    bytes: &[u8],
    work: &mut Work,
) -> JsonResult<bool> {
    let Some(document) = document else {
        if path != b"$" {
            return Err(invalid("new objects must be created at the root"));
        }
        *document = Some(parse(bytes)?);
        return Ok(true);
    };
    let (path, patch) = match Path::parse(path).and_then(|path| Ok((path, parse(bytes)?))) {
        Ok(input) => input,
        Err(error) if error == limit() => return Err(error),
        Err(_) => return Ok(false),
    };
    let locations = edit_locations(document, &path, work)?;
    if locations.is_empty() {
        let Some(steps) = path.insertion() else {
            return Ok(false);
        };
        insert(document, &steps, patch);
    } else {
        let additional_nodes = super::text::nodes(&patch) - 1;
        for location in locations {
            work.mutate(additional_nodes)?;
            work.allocate(bytes.len())?;
            if let Some(value) = at_mut(document, &location) {
                merge_value(value, &patch, work)?;
            }
        }
    }
    Ok(true)
}

fn merge_value(value: &mut Value, patch: &Value, work: &mut Work) -> JsonResult<()> {
    work.visit()?;
    if let (Some(fields), Some(patch)) = (value.as_object_mut(), patch.as_object()) {
        for (key, desired) in patch {
            if desired.is_null() {
                fields.remove(key);
            } else if let Some(existing) = fields.get_mut(key) {
                merge_value(existing, desired, work)?;
            } else {
                fields.insert(key.clone(), desired.clone());
            }
        }
    } else {
        *value = patch.clone();
    }
    Ok(())
}
