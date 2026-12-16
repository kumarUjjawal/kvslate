use bytes::Bytes;
use serde_json::Value as Json;

use crate::resp::Reply;
use crate::storage::{StorageError, Txn, Value};

use super::{Budget, Definition, Error, FieldKind, lookup_field, number_text};
use crate::search::{Field, Kind};

type Tags = Vec<Bytes>;

enum Cell {
    Missing,
    Tag { raw: Bytes, terms: Tags },
    Number(f64),
    Invalid(&'static str),
}

pub(super) struct Document {
    cells: Vec<Cell>,
    pub(super) wrong_type: bool,
}

impl Document {
    pub(super) async fn load(
        txn: &Txn,
        schema: &Definition,
        key: &[u8],
        now: i64,
        budget: &mut Budget,
    ) -> Result<Option<Self>, Error> {
        let Some(root) = txn.load_live(key, now).await? else {
            return Ok(None);
        };
        budget.charge(schema.fields.len() * std::mem::size_of::<Cell>())?;
        let mut cells = Vec::with_capacity(schema.fields.len());
        match root.value {
            Value::Hash {
                generation,
                deadlines,
                ..
            } if schema.kind == Kind::Hash => {
                for field in &schema.fields {
                    cells.push(
                        hash_cell(
                            txn,
                            key,
                            generation,
                            !deadlines.is_empty(),
                            field,
                            now,
                            budget,
                        )
                        .await?,
                    );
                }
            }
            Value::Json(bytes) if schema.kind == Kind::Json => {
                let json = load_json(&bytes, budget)?;
                for field in &schema.fields {
                    cells.push(json_cell(&json, field, budget)?);
                }
            }
            _ => {
                return Ok(Some(Self {
                    cells,
                    wrong_type: true,
                }));
            }
        }
        Ok(Some(Self {
            cells,
            wrong_type: false,
        }))
    }

    pub(super) async fn tags(
        txn: &Txn,
        schema: &Definition,
        key: &[u8],
        number: usize,
        now: i64,
        budget: &mut Budget,
    ) -> Result<Option<Tags>, Error> {
        let Some(root) = txn.load_live(key, now).await? else {
            return Ok(None);
        };
        let field = &schema.fields[number];
        let cell = match root.value {
            Value::Hash {
                generation,
                deadlines,
                ..
            } if schema.kind == Kind::Hash => {
                hash_cell(
                    txn,
                    key,
                    generation,
                    !deadlines.is_empty(),
                    field,
                    now,
                    budget,
                )
                .await?
            }
            Value::Json(bytes) if schema.kind == Kind::Json => {
                json_cell(&load_json(&bytes, budget)?, field, budget)?
            }
            _ => return Ok(None),
        };
        if let Cell::Tag { terms, .. } = cell {
            Ok(Some(terms))
        } else {
            Ok(None)
        }
    }

    pub(super) fn has_tag(&self, schema: &Definition, field: &str, term: &[u8]) -> bool {
        match self.cell(schema, field) {
            Some(Cell::Tag { terms, .. }) => terms.iter().any(|tag| tag.as_ref() == term),
            _ => false,
        }
    }

    pub(super) fn number(&self, schema: &Definition, field: &str) -> Option<f64> {
        match self.cell(schema, field) {
            Some(Cell::Number(number)) => Some(*number),
            _ => None,
        }
    }

    fn cell(&self, schema: &Definition, field: &str) -> Option<&Cell> {
        let number = lookup_field(schema, field.as_bytes())?;
        self.cells.get(number)
    }

    pub(super) fn reply(&self, schema: &Definition, projection: &[usize]) -> Result<Reply, Reply> {
        if self.wrong_type {
            return Err(Reply::error(
                "ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value",
            ));
        }
        let mut values = Vec::with_capacity(projection.len() * 2);
        for &number in projection {
            values.push(Reply::bulk(schema.fields[number].name.clone()));
            values.push(match &self.cells[number] {
                Cell::Missing => Reply::bulk(Bytes::new()),
                Cell::Tag { raw, .. } => Reply::bulk(raw.clone()),
                Cell::Number(number) => Reply::bulk(number_text(*number)),
                Cell::Invalid(message) => return Err(Reply::error(*message)),
            });
        }
        Ok(Reply::Array(values))
    }
}

async fn hash_cell(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    timed: bool,
    field: &Field,
    now: i64,
    budget: &mut Budget,
) -> Result<Cell, Error> {
    let value = if timed {
        txn.get_live_hash_field(key, generation, &field.name, now)
            .await?
    } else {
        txn.get_field(key, generation, &field.name).await?
    };
    let Some(value) = value else {
        return Ok(Cell::Missing);
    };
    budget.charge(value.len())?;
    match field.kind {
        FieldKind::Numeric => {
            let n = std::str::from_utf8(&value)
                .ok()
                .and_then(|text| text.trim_ascii().parse::<f64>().ok())
                .filter(|n| n.is_finite());
            Ok(n.map_or(Cell::Invalid("ERR not started as a number"), Cell::Number))
        }
        FieldKind::Tag {
            separator,
            case_sensitive,
        } => tag_cell(
            value.split(|&byte| byte == separator).map(trim),
            separator,
            case_sensitive,
            budget,
        ),
    }
}

fn trim(mut value: &[u8]) -> &[u8] {
    while value.first().is_some_and(u8::is_ascii_whitespace) {
        value = &value[1..];
    }
    while value.last().is_some_and(u8::is_ascii_whitespace) {
        value = &value[..value.len() - 1];
    }
    value
}

fn load_json(bytes: &[u8], budget: &mut Budget) -> Result<Json, Error> {
    budget.charge(bytes.len())?;
    serde_json::from_slice(bytes).map_err(|_| Error::Storage(StorageError::Format))
}

// Search paths are single-value lookups. An array can supply several TAG terms.
fn value_at<'a>(mut json: &'a Json, path: &[u8]) -> Option<&'a Json> {
    let mut path = std::str::from_utf8(path).ok()?;
    if let Some(rest) = path.strip_prefix('$') {
        path = rest.strip_prefix('.').unwrap_or(rest);
    }
    if path.is_empty() {
        return Some(json);
    }
    while !path.is_empty() {
        if let Some(rest) = path.strip_prefix('[') {
            let (index, rest) = rest.split_once(']')?;
            json = if let Ok(index) = index.parse::<i64>() {
                let array = json.as_array()?;
                let index = if index < 0 {
                    array.len() as i64 + index
                } else {
                    index
                };
                array.get(usize::try_from(index).ok()?)?
            } else {
                let key = index
                    .strip_prefix('"')
                    .and_then(|key| key.strip_suffix('"'))
                    .or_else(|| {
                        index
                            .strip_prefix('\'')
                            .and_then(|key| key.strip_suffix('\''))
                    })?;
                json.get(key)?
            };
            path = rest.strip_prefix('.').unwrap_or(rest);
        } else {
            let end = path.find(['.', '[']).unwrap_or(path.len());
            json = json.get(&path[..end])?;
            path = path[end..].strip_prefix('.').unwrap_or(&path[end..]);
        }
    }
    Some(json)
}

fn json_cell(json: &Json, field: &Field, budget: &mut Budget) -> Result<Cell, Error> {
    let Some(value) = value_at(json, &field.name).filter(|v| !v.is_null()) else {
        return Ok(Cell::Missing);
    };
    match field.kind {
        FieldKind::Tag {
            separator,
            case_sensitive,
        } => match value {
            Json::String(text) => tag_cell(
                text.as_bytes().split(|&byte| byte == separator).map(trim),
                separator,
                case_sensitive,
                budget,
            ),
            Json::Array(values) if values.iter().all(Json::is_string) => tag_cell(
                values
                    .iter()
                    .map(|value| value.as_str().unwrap().as_bytes()),
                separator,
                case_sensitive,
                budget,
            ),
            _ => Ok(Cell::Invalid(
                "ERR json value must be a string or array of strings for tag fields",
            )),
        },
        FieldKind::Numeric => Ok(value.as_f64().map_or_else(
            || {
                Cell::Invalid(match value {
                    Json::String(_) => "ERR json value cannot be string for numeric fields",
                    Json::Array(_) => "ERR json value cannot be array for numeric fields",
                    Json::Bool(_) => "ERR json value cannot be boolean for numeric fields",
                    _ => "ERR json value cannot be object for numeric fields",
                })
            },
            Cell::Number,
        )),
    }
}

fn tag_cell<'a>(
    values: impl Iterator<Item = &'a [u8]>,
    separator: u8,
    case_sensitive: bool,
    budget: &mut Budget,
) -> Result<Cell, Error> {
    let mut raw = Vec::new();
    let mut terms = Vec::new();
    for (number, value) in values.enumerate() {
        budget.charge(value.len() + 1)?;
        if number != 0 {
            raw.push(separator);
        }
        raw.extend_from_slice(value);
        if !value.is_empty() {
            budget.charge(value.len() + std::mem::size_of::<Bytes>())?;
            let mut term = value.to_vec();
            if !case_sensitive {
                term.make_ascii_lowercase();
            }
            terms.push(Bytes::from(term));
        }
    }
    Ok(Cell::Tag {
        raw: raw.into(),
        terms,
    })
}
