mod catalog;
mod query;

use serde::{Deserialize, Serialize};
use slatedb::DbIterator;

use crate::command::search::Request;
use crate::keyspace::Scope;
use crate::resp::Reply;
use crate::storage::{StorageError, Txn};

pub(crate) use catalog::{Maintenance, Writes};

pub(crate) const FORMAT_ID: u8 = 17;
pub(crate) const MAX_FIELDS: usize = 16;
pub(crate) const MAX_PREFIXES: usize = 16;
pub(crate) const MAX_IDENTIFIER: usize = 256;

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) enum Kind {
    Hash,
    Json,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Definition {
    pub(crate) kind: Kind,
    pub(crate) prefixes: Vec<Vec<u8>>,
    // The pin lists fields in byte order. Keep that order for stable replies.
    pub(crate) fields: Vec<Field>,
}

impl Definition {
    fn matches(&self, key: &[u8]) -> bool {
        self.prefixes.is_empty() || self.prefixes.iter().any(|prefix| key.starts_with(prefix))
    }
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub(crate) struct Field {
    pub(crate) name: Vec<u8>,
    pub(crate) kind: FieldKind,
    pub(crate) no_index: bool,
}

#[derive(Clone, Copy, Debug, Deserialize, PartialEq, Serialize)]
pub(crate) enum FieldKind {
    Tag { separator: u8, case_sensitive: bool },
    Numeric,
}

impl Field {
    fn info(&self) -> Reply {
        let (kind, properties) = match self.kind {
            FieldKind::Tag {
                separator,
                case_sensitive,
            } => (
                "tag",
                vec![
                    Reply::Simple("separator"),
                    Reply::bulk(vec![separator]),
                    Reply::Simple("case_sensitive"),
                    Reply::Boolean(case_sensitive),
                ],
            ),
            FieldKind::Numeric => ("numeric", vec![]),
        };
        Reply::Array(vec![
            Reply::Simple("identifier"),
            Reply::bulk(self.name.clone()),
            Reply::Simple("type"),
            Reply::bulk(kind),
            Reply::Simple("properties"),
            Reply::Array(properties),
        ])
    }
}

pub(crate) struct Scan {
    pub(crate) iterator: DbIterator,
    pub(crate) prefix_len: usize,
}

impl Scan {
    async fn next(&mut self) -> Result<Option<slatedb::KeyValue>, StorageError> {
        let Some(mut row) = self.iterator.next().await? else {
            return Ok(None);
        };
        row.key = row.key.slice(self.prefix_len..);
        Ok(Some(row))
    }
}

pub(crate) fn limit() -> Reply {
    Reply::error("ERR Kvslate search exceeds its work limit")
}

fn missing() -> Reply {
    Reply::error("ERR index not found")
}

pub(crate) async fn evaluate(
    txn: &Txn,
    scope: Scope,
    request: Request,
    now: i64,
) -> Result<Reply, StorageError> {
    match request {
        Request::Create(name, schema) => catalog::create(txn, scope, name, schema).await,
        Request::Drop(name) => catalog::drop_index(txn, scope, name).await,
        Request::List => catalog::list(txn, scope).await,
        Request::Info(name) => Ok(catalog::get(txn, scope, name)
            .await?
            .map_or_else(missing, |i| i.info())),
        Request::Tags(name, field) => query::tags(txn, scope, name, field, now).await,
        Request::Query(query) => query::execute(txn, scope, query, now).await,
    }
}
