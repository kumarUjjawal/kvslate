mod document;
mod plan;
mod syntax;

use bytes::Bytes;
use std::collections::BTreeSet;

use crate::command::search::Query;
use crate::keyspace::Scope;
use crate::resp::{MAX_REPLY, Reply};
use crate::storage::{StorageError, Txn};

use super::{Definition, FieldKind, catalog, limit};
use document::Document;
use plan::Plan;

const MAX_DOCUMENTS: usize = 4096;
const MAX_RESULTS: usize = 4096;

#[derive(Debug, thiserror::Error)]
enum Error {
    #[error(transparent)]
    Storage(#[from] StorageError),
    #[error("search work limit")]
    Limit,
}

struct Budget {
    documents: usize,
    memory: usize,
}

impl Budget {
    fn new() -> Self {
        Self {
            documents: MAX_DOCUMENTS,
            memory: MAX_REPLY,
        }
    }

    fn document(&mut self, key: &[u8]) -> Result<(), Error> {
        self.documents = self.documents.checked_sub(1).ok_or(Error::Limit)?;
        self.charge(key.len() + 128)
    }

    fn charge(&mut self, bytes: usize) -> Result<(), Error> {
        self.memory = self.memory.checked_sub(bytes).ok_or(Error::Limit)?;
        Ok(())
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
struct Span {
    min: f64,
    max: f64,
}

impl Span {
    const ALL: Self = Self {
        min: f64::NEG_INFINITY,
        max: f64::INFINITY,
    };

    fn contains(self, value: f64) -> bool {
        self.min <= value && value < self.max
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Comparison {
    Lt,
    Le,
    Gt,
    Ge,
    Eq,
    Ne,
}

impl Comparison {
    const TOKENS: [(&'static str, Self); 6] = [
        ("<=", Self::Le),
        (">=", Self::Ge),
        ("!=", Self::Ne),
        ("<", Self::Lt),
        (">", Self::Gt),
        ("=", Self::Eq),
    ];

    fn span(self, value: f64) -> Option<Span> {
        let (min, max) = match self {
            Self::Lt => (f64::NEG_INFINITY, value),
            Self::Le => (f64::NEG_INFINITY, value.next_up()),
            Self::Gt => (value.next_up(), f64::INFINITY),
            Self::Ge => (value, f64::INFINITY),
            Self::Eq => (value, value.next_up()),
            Self::Ne => return None,
        };
        Some(Span { min, max })
    }

    fn invert(self) -> Self {
        match self {
            Self::Lt => Self::Ge,
            Self::Le => Self::Gt,
            Self::Gt => Self::Le,
            Self::Ge => Self::Lt,
            Self::Eq => Self::Ne,
            Self::Ne => Self::Eq,
        }
    }

    fn label(self) -> &'static str {
        Self::TOKENS
            .iter()
            .find(|(_, candidate)| *candidate == self)
            .unwrap()
            .0
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Expr {
    True,
    False,
    Tag(String, Vec<u8>, bool),
    Range(String, Span),
    Compare(String, Comparison, f64),
    Not(Box<Expr>),
    Or(Vec<Expr>),
    And(Vec<Expr>),
}

impl Expr {
    fn and(mut terms: Vec<Self>) -> Self {
        if terms.len() == 1 {
            terms.pop().unwrap()
        } else {
            Self::And(terms)
        }
    }

    fn or(mut terms: Vec<Self>) -> Self {
        if terms.len() == 1 {
            terms.pop().unwrap()
        } else {
            Self::Or(terms)
        }
    }

    fn check(&mut self, schema: &Definition, index: &[u8]) -> Result<(), Reply> {
        match self {
            Self::Tag(field, term, _) => {
                let FieldKind::Tag {
                    separator,
                    case_sensitive,
                } = schema.fields[field_number(schema, index, field.as_bytes())?].kind
                else {
                    return Err(Reply::error(format!(
                        "ERR field `{field}` is not a tag field"
                    )));
                };
                if term.is_empty() {
                    return Err(Reply::error("ERR tag cannot be an empty string"));
                }
                if term.contains(&separator) {
                    return Err(Reply::error(format!(
                        "ERR tag cannot contain the separator `{}`",
                        char::from(separator)
                    )));
                }
                if !case_sensitive {
                    term.make_ascii_lowercase();
                }
            }
            Self::Range(field, _) | Self::Compare(field, _, _) => {
                if schema.fields[field_number(schema, index, field.as_bytes())?].kind
                    != FieldKind::Numeric
                {
                    return Err(Reply::error(format!(
                        "ERR field `{field}` is not a numeric field"
                    )));
                }
            }
            Self::Not(term) => term.check(schema, index)?,
            Self::Or(terms) | Self::And(terms) => {
                for term in terms {
                    term.check(schema, index)?;
                }
            }
            Self::True | Self::False => {}
        }
        Ok(())
    }

    fn matches(&self, document: &Document, schema: &Definition) -> bool {
        match self {
            Self::True => true,
            Self::False => false,
            Self::Tag(field, term, invert) => document.has_tag(schema, field, term) != *invert,
            Self::Range(field, span) => document
                .number(schema, field)
                .is_some_and(|value| span.contains(value)),
            Self::Compare(field, cmp, value) => {
                let number = document.number(schema, field);
                match cmp.span(*value) {
                    Some(span) => number.is_some_and(|number| span.contains(number)),
                    None => number.is_some_and(|number| number != *value),
                }
            }
            Self::Not(term) => !term.matches(document, schema),
            Self::Or(terms) => terms.iter().any(|term| term.matches(document, schema)),
            Self::And(terms) => terms.iter().all(|term| term.matches(document, schema)),
        }
    }
}

fn lookup_field(schema: &Definition, field: &[u8]) -> Option<usize> {
    schema
        .fields
        .binary_search_by(|candidate| candidate.name.as_slice().cmp(field))
        .ok()
}

fn display(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).replace(['\r', '\n'], " ")
}

fn field_number(schema: &Definition, index: &[u8], field: &[u8]) -> Result<usize, Reply> {
    lookup_field(schema, field).ok_or_else(|| {
        Reply::error(format!(
            "ERR field `{}` not found in index `{}`",
            display(field),
            display(index)
        ))
    })
}

fn number_text(value: f64) -> String {
    if !value.is_finite() {
        return value.to_string();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent = exponent.parse::<i32>().unwrap();
    if (-4..=15).contains(&exponent) {
        value.to_string()
    } else {
        format!("{mantissa}e{exponent:+03}")
    }
}

fn query_reply(result: Result<Reply, Error>) -> Result<Reply, StorageError> {
    match result {
        Ok(reply) => Ok(reply),
        Err(Error::Limit) => Ok(limit()),
        Err(Error::Storage(error)) => Err(error),
    }
}

fn building() -> Reply {
    Reply::error("TRYAGAIN Kvslate search index is building")
}

pub(super) async fn execute(
    txn: &Txn,
    scope: Scope,
    mut query: Query,
    now: i64,
) -> Result<Reply, StorageError> {
    let mut expression = match syntax::parse(&mut query) {
        Ok(expression) => expression,
        Err(reply) => return Ok(reply),
    };
    let name = query.index.take().unwrap();
    let Some(index) = catalog::get(txn, scope, name.clone()).await? else {
        return Ok(Reply::error(format!(
            "ERR index `{}` not found",
            display(&name)
        )));
    };
    let schema = &index.state.schema;
    if let Err(reply) = expression.check(schema, &name) {
        return Ok(reply);
    }
    let mut projection = Vec::new();
    for field in &query.projection {
        match field_number(schema, &name, field) {
            Ok(number) => projection.push(number),
            Err(reply) => return Ok(reply),
        }
    }
    projection.sort_unstable();
    projection.dedup();
    let sort = if let Some((field, descending)) = query.sort {
        match field_number(schema, &name, &field) {
            Ok(n) if schema.fields[n].kind == FieldKind::Numeric => {
                Some((display(&field), descending))
            }
            Ok(_) => {
                return Ok(Reply::error(format!(
                    "ERR field `{}` is not sortable",
                    display(&field)
                )));
            }
            Err(reply) => return Ok(reply),
        }
    } else {
        None
    };
    let plan = Plan::new(schema, expression, sort);
    if query.explain {
        let fields = if query.projection.is_empty() {
            "*".to_string()
        } else {
            query
                .projection
                .iter()
                .map(|field| display(field))
                .collect::<Vec<_>>()
                .join(", ")
        };
        let mut text = plan.describe(&display(&name));
        if let Some((skip, count)) = query.limit {
            text = format!("(limit {skip}, {count}: {text})");
        }
        return Ok(Reply::bulk(format!("project {fields}: {text}")));
    }
    if !index.ready() {
        return Ok(building());
    }
    if projection.is_empty() {
        projection.extend(0..schema.fields.len());
    }
    query_reply(search(txn, &index, &plan, &projection, query.limit, now).await)
}

async fn search(
    txn: &Txn,
    index: &catalog::Index,
    plan: &Plan,
    projection: &[usize],
    page: Option<(usize, usize)>,
    now: i64,
) -> Result<Reply, Error> {
    let (skip, count) = page.unwrap_or((0, MAX_RESULTS));
    if count == 0 || matches!(plan, Plan::Empty) {
        return Ok(Reply::Array(vec![Reply::Integer(0)]));
    }
    if count > MAX_RESULTS || skip > MAX_DOCUMENTS {
        return Err(Error::Limit);
    }
    let schema = &index.state.schema;
    let mut scan = index.documents(txn).await?;
    let mut budget = Budget::new();
    let mut hits = Vec::new();
    while let Some(row) = scan.next().await? {
        budget.document(&row.key)?;
        let Some(document) = Document::load(txn, schema, &row.key, now, &mut budget).await? else {
            continue;
        };
        if let Some(rank) = plan.rank(&document, schema) {
            budget.charge(rank.bytes())?;
            hits.push((row.key, rank, document));
        }
    }
    hits.sort_unstable_by(|(a_key, a, _), (b_key, b, _)| a.compare(b, a_key, b_key));
    let mut rows = vec![Reply::Integer(0)];
    let mut bytes = 16;
    for (key, _, doc) in hits.into_iter().skip(skip).take(count) {
        let fields = match doc.reply(schema, projection) {
            Ok(reply) => reply,
            Err(reply) => return Ok(reply),
        };
        let key = Reply::bulk(key);
        bytes += key.encoded_upper_bound() + fields.encoded_upper_bound();
        if bytes > MAX_REPLY {
            return Err(Error::Limit);
        }
        rows.extend([key, fields]);
    }
    rows[0] = Reply::Integer(((rows.len() - 1) / 2) as i64);
    Ok(Reply::Array(rows))
}

pub(super) async fn tags(
    txn: &Txn,
    scope: Scope,
    name: Bytes,
    field: Bytes,
    now: i64,
) -> Result<Reply, StorageError> {
    let Some(index) = catalog::get(txn, scope, name.clone()).await? else {
        let namespace = match txn.namespace(scope.namespace.0).await? {
            Some(record) => display(&record.name),
            None => "__namespace".into(),
        };
        return Ok(Reply::error(format!(
            "ERR Index '{}' not found in namespace '{namespace}'",
            display(&name)
        )));
    };
    if !index.ready() {
        return Ok(building());
    }
    let schema = &index.state.schema;
    let Some(number) = lookup_field(schema, &field).filter(|&number| {
        matches!(schema.fields[number].kind, FieldKind::Tag { .. })
            && !schema.fields[number].no_index
    }) else {
        return Ok(Reply::Set(Vec::new()));
    };
    query_reply(tag_values(txn, &index, number, now).await)
}

async fn tag_values(
    txn: &Txn,
    index: &catalog::Index,
    field: usize,
    now: i64,
) -> Result<Reply, Error> {
    let mut values = BTreeSet::new();
    let mut scan = index.documents(txn).await?;
    let mut budget = Budget::new();
    while let Some(row) = scan.next().await? {
        budget.document(&row.key)?;
        if let Some(values_for_key) =
            Document::tags(txn, &index.state.schema, &row.key, field, now, &mut budget).await?
        {
            values.extend(values_for_key);
            if values.len() > MAX_RESULTS {
                return Err(Error::Limit);
            }
        }
    }
    Ok(Reply::Set(values.into_iter().map(Reply::bulk).collect()))
}
