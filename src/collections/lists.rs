use bytes::Bytes;

use super::{Context, ranks};
use crate::command::{
    blocking::{Blocking, Operation},
    integer,
    lists::{List, SortOptions, SortPattern},
    zsets::parse_score,
};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::Reply;
use crate::storage::{Root, StorageError, Txn, Value};

pub(super) async fn evaluate(
    context: Context<'_>,
    _scope: Scope,
    command: List,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    let command = match command {
        List::Sort(options) => {
            return match sort(&context, options, work).await {
                Ok(reply) | Err(SortError::Command(reply)) => Ok(reply.into()),
                Err(SortError::Storage(error)) => Err(error),
            };
        }
        command => command,
    };
    let span = match ListSpan::load(&context) {
        Ok(span) => span,
        Err(reply) => return Ok(reply.into()),
    };
    let ListSpan { generation, lo, hi } = span;
    let count = span.count();
    let txn = context.txn;
    let key = context.key;
    Ok(match command {
        List::Sort(_) => unreachable!(),
        List::Push {
            left,
            existing,
            values,
        } => {
            if existing && generation.is_none() {
                return Ok(Reply::Integer(0).into());
            }
            let n = values.len() as i64;
            let Some((first, last)) = span.extend(left, n) else {
                return Ok(position_limit().into());
            };
            let generation = context.generation(generation).await?;
            for (offset, value) in values.into_iter().enumerate() {
                let pos = if left {
                    lo - 1 - offset as i64
                } else {
                    hi + 1 + offset as i64
                };
                txn.put_field(key, generation, &index(pos), value)?;
            }
            context.replace(Some(Value::List {
                generation,
                left: first,
                right: last,
            }))?;
            Reply::Integer(count + n)
        }
        List::Pop {
            left,
            count: request,
        } => {
            pop(
                &context,
                span,
                left,
                request.unwrap_or(1),
                if request.is_some() {
                    PopReply::Array
                } else {
                    PopReply::Item
                },
                work,
            )
            .await?
        }
        List::Move {
            destination,
            from_left,
            to_left,
        } => move_item(&context, span, &destination, from_left, to_left, work).await?,
        List::MultiPop {
            remaining_keys,
            left,
            count,
        } => multi_pop(context, span, &remaining_keys, left, count, work).await?,
        List::Count => Reply::Integer(count),
        List::Index(index) => {
            let Some(generation) = generation else {
                return Ok(Reply::Bulk(None).into());
            };
            let position = match list_position(&index, lo, count) {
                Ok(Some(position)) => position,
                Ok(None) => return Ok(Reply::Bulk(None).into()),
                Err(reply) => return Ok(reply.into()),
            };
            Reply::bulk(item_at(&context, generation, position).await?)
        }
        List::Set { index: rank, value } => {
            let Some(generation) = generation else {
                return Ok(Reply::error("ERR no such key").into());
            };
            let position = match list_position(&rank, lo, count) {
                Ok(Some(position)) => position,
                Ok(None) => return Ok(Reply::error("ERR index out of range").into()),
                Err(reply) => return Ok(reply.into()),
            };
            txn.put_field(key, generation, &index(position), value)?;
            // The root revision also records element edits for WATCH.
            context.replace(Some(Value::List {
                generation,
                left: lo,
                right: hi,
            }))?;
            Reply::Simple("OK")
        }
        List::Insert {
            before,
            pivot,
            value,
        } => {
            let Some(generation) = generation else {
                return Ok(Reply::Integer(0).into());
            };
            let mut slot = None;
            for rank in 0..count {
                if rank == work.rows {
                    return Ok(operation_limit().into());
                }
                if item_at(&context, generation, lo + rank).await? == pivot {
                    slot = Some((rank + i64::from(!before), rank + 1));
                    break;
                }
            }
            let Some((slot, examined)) = slot else {
                return Ok(Reply::Integer(-1).into());
            };
            let Some((first, last, shift_left)) = insert_bounds(lo, hi, count, slot) else {
                return Ok(position_limit().into());
            };
            let shifted = if shift_left { 0..slot } else { slot..count };
            let moves = shifted.end - shifted.start;
            if moves > (work.rows - examined).min(work.mutations - 1) {
                return Ok(operation_limit().into());
            }
            let mut copied = Vec::with_capacity(moves as usize);
            let mut bytes = value.len();
            for rank in shifted {
                let item = item_at(&context, generation, lo + rank).await?;
                bytes += item.len();
                if bytes > work.temporary_bytes {
                    return Ok(operation_limit().into());
                }
                copied.push((first + rank + i64::from(!shift_left), item));
            }
            for (position, item) in copied {
                txn.put_field(key, generation, &index(position), item)?;
            }
            txn.put_field(key, generation, &index(first + slot), value)?;
            context.replace(Some(Value::List {
                generation,
                left: first,
                right: last,
            }))?;
            Reply::Integer(count + 1)
        }
        List::Position {
            value,
            rank,
            count: requested,
            max_len,
        } => {
            let mut matches = Vec::new();
            let mut skip = rank.abs() - 1;
            let mut size = 16;
            if let Some(generation) = generation {
                let scan = if max_len == 0 {
                    count
                } else {
                    count.min(max_len)
                };
                let reverse = rank < 0;
                let (first, last) = if reverse {
                    (hi - (scan - 1), hi)
                } else {
                    (lo, lo + (scan - 1))
                };
                let mut rows = txn
                    .scan_field_range(key, generation, &index(first), &index(last), reverse)
                    .await?;
                for offset in 0..scan {
                    if offset == work.rows {
                        return Ok(operation_limit().into());
                    }
                    let rank = if reverse { count - 1 - offset } else { offset };
                    let (position, item) = rows.next().await?.ok_or(StorageError::Format)?;
                    if position.as_ref() != index(lo + rank) {
                        return Err(StorageError::Format);
                    }
                    if item != value {
                        continue;
                    }
                    if skip > 0 {
                        skip -= 1;
                    } else if let Some(requested) = requested {
                        size += 24;
                        if size > work.reply_bytes {
                            return Ok(reply_limit().into());
                        }
                        matches.push(Reply::Integer(rank));
                        if matches.len() as i64 == requested {
                            break;
                        }
                    } else {
                        return Ok(Reply::Integer(rank).into());
                    }
                }
            }
            if requested.is_some() {
                Reply::Array(matches)
            } else {
                Reply::Bulk(None)
            }
        }
        List::Trim { start, end } => {
            let Some(generation) = generation else {
                return Ok(Reply::Simple("OK").into());
            };
            let keep = ranks(start, end, count);
            if keep.is_empty() {
                context.replace(None)?;
            } else if keep.start != 0 || keep.end != count {
                let removed = count - (keep.end - keep.start);
                if removed > work.mutations
                    || removed as usize > work.temporary_bytes / list_key_bytes(key)
                {
                    return Ok(operation_limit().into());
                }
                for rank in (0..keep.start).chain(keep.end..count) {
                    txn.delete_field(key, generation, &index(lo + rank))?;
                }
                context.replace(Some(Value::List {
                    generation,
                    left: lo + keep.start,
                    right: lo + (keep.end - 1),
                }))?;
            }
            Reply::Simple("OK")
        }
        List::Remove {
            count: limit,
            value,
        } => {
            let Some(generation) = generation else {
                return Ok(Reply::Integer(0).into());
            };
            if count > work.rows {
                return Ok(operation_limit().into());
            }
            let mut items = Vec::with_capacity(count as usize);
            let mut size = 0;
            let mut rows = txn
                .scan_field_range(key, generation, &index(lo), &index(hi), false)
                .await?;
            for rank in 0..count {
                let (position, item) = rows.next().await?.ok_or(StorageError::Format)?;
                if position.as_ref() != index(lo + rank) {
                    return Err(StorageError::Format);
                }
                size += item.len();
                if size > work.temporary_bytes {
                    return Ok(operation_limit().into());
                }
                items.push((rank, item));
            }
            if limit < 0 {
                items.reverse();
            }
            let mut removed = 0;
            items.retain(|(_, item)| {
                if (limit == 0 || (removed as u64) < limit.unsigned_abs()) && *item == value {
                    removed += 1;
                    false
                } else {
                    true
                }
            });
            if removed == count {
                context.replace(None)?;
            } else if removed > 0 {
                if limit < 0 {
                    items.reverse();
                }
                let shifted = items
                    .iter()
                    .enumerate()
                    .filter(|(rank, (previous, _))| *rank as i64 != *previous);
                let staged_bytes = shifted
                    .map(|(_, (_, item))| list_key_bytes(key) + item.len())
                    .sum::<usize>()
                    + removed as usize * list_key_bytes(key);
                if staged_bytes > work.temporary_bytes {
                    return Ok(operation_limit().into());
                }
                for (rank, (previous, item)) in (0..).zip(items) {
                    if previous != rank {
                        txn.put_field(key, generation, &index(lo + rank), item)?;
                    }
                }
                for rank in (count - removed)..count {
                    txn.delete_field(key, generation, &index(lo + rank))?;
                }
                context.replace(Some(Value::List {
                    generation,
                    left: lo,
                    right: hi - removed,
                }))?;
            }
            Reply::Integer(removed)
        }
        List::Range { start, end } => {
            let Some(generation) = generation else {
                return Ok(Reply::Array(vec![]).into());
            };
            let range = ranks(start, end, count);
            if range.end - range.start > work.rows {
                return Ok(reply_limit().into());
            }
            if range.is_empty() {
                return Ok(Reply::Array(vec![]).into());
            }
            let mut rows = txn
                .scan_field_range(
                    key,
                    generation,
                    &index(lo + range.start),
                    &index(lo + (range.end - 1)),
                    false,
                )
                .await?;
            let mut items = Vec::new();
            let mut size = 16;
            for rank in range {
                let (position, item) = rows.next().await?.ok_or(StorageError::Format)?;
                if position.as_ref() != index(lo + rank) {
                    return Err(StorageError::Format);
                }
                size += 16 + item.len();
                if size > work.reply_bytes {
                    return Ok(reply_limit().into());
                }
                items.push(Reply::bulk(Bytes::copy_from_slice(&item)));
            }
            Reply::Array(items)
        }
    }
    .into())
}

#[derive(Clone, Copy)]
struct ListSpan {
    generation: Option<u64>,
    lo: i64,
    hi: i64,
}

impl ListSpan {
    fn load(context: &Context<'_>) -> Result<Self, Reply> {
        Ok(match context.live().map(|root| &root.value) {
            Some(Value::List {
                generation,
                left,
                right,
            }) => Self {
                generation: Some(*generation),
                lo: *left,
                hi: *right,
            },
            Some(_) => return Err(wrong_type()),
            None => Self {
                generation: None,
                lo: 0,
                hi: -1,
            },
        })
    }

    fn count(self) -> i64 {
        self.hi - self.lo + 1
    }

    fn extend(self, left: bool, n: i64) -> Option<(i64, i64)> {
        self.count().checked_add(n)?;
        if left {
            self.lo.checked_sub(n).map(|lo| (lo, self.hi))
        } else {
            self.hi.checked_add(n).map(|hi| (self.lo, hi))
        }
    }

    fn after_pop(self, left: bool, n: i64, generation: u64) -> Option<Value> {
        (n < self.count()).then(|| Value::List {
            generation,
            left: if left { self.lo + n } else { self.lo },
            right: if left { self.hi } else { self.hi - n },
        })
    }

    fn at(self, left: bool, offset: i64) -> i64 {
        if left {
            self.lo + offset
        } else {
            self.hi - offset
        }
    }
}

enum PopReply {
    Item,
    Array,
    KeyAndArray,
    KeyAndItem,
}

pub(crate) async fn blocking_list(
    txn: &Txn,
    now: i64,
    work: &WorkBudget,
    command: &Blocking,
) -> Result<Reply, StorageError> {
    for key in &command.keys {
        let candidate = Context::load(txn, key, now).await?;
        let span = match ListSpan::load(&candidate) {
            Ok(span) => span,
            Err(reply) => return Ok(reply),
        };
        if span.generation.is_none() {
            continue;
        }
        return match &command.operation {
            Operation::ListMove {
                destination,
                from_left,
                to_left,
            } => move_item(&candidate, span, destination, *from_left, *to_left, work).await,
            Operation::ListPop { left, count } => {
                let shape = if count.is_some() {
                    PopReply::KeyAndArray
                } else {
                    PopReply::KeyAndItem
                };
                pop(&candidate, span, *left, count.unwrap_or(1), shape, work).await
            }
            _ => unreachable!("expected a blocking list command"),
        };
    }
    Ok(Reply::NullArray)
}

async fn pop(
    context: &Context<'_>,
    span: ListSpan,
    left: bool,
    count: i64,
    shape: PopReply,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let Some(generation) = span.generation else {
        return Ok(match shape {
            PopReply::Item => Reply::Bulk(None),
            _ => Reply::NullArray,
        });
    };
    let take = count.min(span.count());
    if take > work.rows.min(work.mutations) {
        return Ok(reply_limit());
    }
    let mut items = Vec::with_capacity(take as usize);
    let mut size = if matches!(shape, PopReply::KeyAndArray | PopReply::KeyAndItem) {
        48 + context.key.len()
    } else {
        16
    };
    for offset in 0..take {
        let item = item_at(context, generation, span.at(left, offset)).await?;
        size += 16 + item.len();
        if size > work.reply_bytes {
            return Ok(reply_limit());
        }
        items.push(Reply::bulk(item));
    }
    for offset in 0..take {
        context
            .txn
            .delete_field(context.key, generation, &index(span.at(left, offset)))?;
    }
    if take > 0 {
        context.replace(span.after_pop(left, take, generation))?;
    }
    Ok(match shape {
        PopReply::Item => items.pop().unwrap_or(Reply::Bulk(None)),
        PopReply::Array => Reply::Array(items),
        PopReply::KeyAndItem => Reply::Array(vec![
            Reply::bulk(Bytes::copy_from_slice(context.key)),
            items.pop().ok_or(StorageError::Format)?,
        ]),
        PopReply::KeyAndArray => Reply::Array(vec![
            Reply::bulk(Bytes::copy_from_slice(context.key)),
            Reply::Array(items),
        ]),
    })
}

async fn multi_pop(
    first: Context<'_>,
    span: ListSpan,
    keys: &[Bytes],
    left: bool,
    count: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    if span.generation.is_some() {
        return pop(&first, span, left, count, PopReply::KeyAndArray, work).await;
    }
    for key in keys {
        let candidate = Context::load(first.txn, key, first.now).await?;
        match ListSpan::load(&candidate) {
            Ok(span) if span.generation.is_some() => {
                return pop(&candidate, span, left, count, PopReply::KeyAndArray, work).await;
            }
            Ok(_) => {}
            Err(reply) => return Ok(reply),
        }
    }
    Ok(Reply::NullArray)
}

async fn move_item(
    source: &Context<'_>,
    span: ListSpan,
    destination: &[u8],
    from_left: bool,
    to_left: bool,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let Some(generation) = span.generation else {
        return Ok(Reply::Bulk(None));
    };
    let from = span.at(from_left, 0);
    if source.key == destination {
        let Some((lo, hi)) = rotation_bounds(span, from_left, to_left) else {
            return Ok(position_limit());
        };
        let value = item_at(source, generation, from).await?;
        if (lo, hi) != (span.lo, span.hi) {
            let to = if to_left { lo } else { hi };
            source
                .txn
                .put_field(source.key, generation, &index(to), value.clone())?;
            source
                .txn
                .delete_field(source.key, generation, &index(from))?;
        }
        source.replace(Some(Value::List {
            generation,
            left: lo,
            right: hi,
        }))?;
        return Ok(Reply::bulk(value));
    }

    let target = Context::load(source.txn, destination, source.now).await?;
    let target_span = match ListSpan::load(&target) {
        Ok(span) => span,
        Err(reply) => return Ok(reply),
    };
    let Some((left, right)) = target_span.extend(to_left, 1) else {
        return Ok(position_limit());
    };
    let value = item_at(source, generation, from).await?;
    if 16 + value.len() > work.reply_bytes {
        return Ok(reply_limit());
    }
    let target_generation = target.generation(target_span.generation).await?;
    let to = if to_left { left } else { right };
    target
        .txn
        .put_field(target.key, target_generation, &index(to), value.clone())?;
    target.replace(Some(Value::List {
        generation: target_generation,
        left,
        right,
    }))?;
    source
        .txn
        .delete_field(source.key, generation, &index(from))?;
    source.replace(span.after_pop(from_left, 1, generation))?;
    Ok(Reply::bulk(value))
}

fn rotation_bounds(span: ListSpan, from_left: bool, to_left: bool) -> Option<(i64, i64)> {
    if from_left == to_left || span.count() == 1 {
        Some((span.lo, span.hi))
    } else if from_left {
        Some((span.lo + 1, span.hi.checked_add(1)?))
    } else {
        Some((span.lo.checked_sub(1)?, span.hi - 1))
    }
}

enum SortError {
    Command(Reply),
    Storage(StorageError),
}

impl From<StorageError> for SortError {
    fn from(error: StorageError) -> Self {
        Self::Storage(error)
    }
}

struct SortBudget {
    rows: i64,
    bytes: usize,
}

impl SortBudget {
    fn charge(&mut self, rows: i64, bytes: usize) -> Result<(), SortError> {
        if rows > self.rows || bytes > self.bytes {
            return Err(SortError::Command(operation_limit()));
        }
        self.rows -= rows;
        self.bytes -= bytes;
        Ok(())
    }
}

struct SortItem {
    member: Bytes,
    alpha: Option<Bytes>,
    score: f64,
}

impl SortItem {
    fn new(member: Bytes) -> Self {
        Self {
            member,
            alpha: None,
            score: 0.0,
        }
    }
}

async fn sort(
    context: &Context<'_>,
    options: SortOptions,
    work: &WorkBudget,
) -> Result<Reply, SortError> {
    let mut budget = SortBudget {
        rows: work.rows,
        bytes: work.temporary_bytes,
    };
    let mut items = sort_source(context, &mut budget).await?;
    if !matches!(options.by, Some(SortPattern::Literal)) {
        for item in &mut items {
            let weight = match &options.by {
                Some(pattern) => sort_lookup(context, pattern, &item.member, &mut budget).await?,
                None => Some(item.member.clone()),
            };
            if options.alpha {
                item.alpha = weight;
            } else if let Some(weight) = weight {
                item.score = sort_score(&weight)?;
            }
        }
        items.sort_unstable_by(|a, b| {
            let order = if options.alpha {
                a.alpha.cmp(&b.alpha)
            } else {
                a.score
                    .partial_cmp(&b.score)
                    .expect("sort scores are never NaN")
            };
            order.then_with(|| a.member.cmp(&b.member))
        });
    }
    if options.descending {
        items.reverse();
    }
    let offset = options.offset.min(items.len() as i64);
    let take = if options.count < 0 {
        items.len() as i64 - offset
    } else {
        options.count.min(items.len() as i64 - offset)
    };
    let output_len = take * options.get.len().max(1) as i64;
    if output_len > work.rows || options.destination.is_some() && output_len > work.mutations {
        return Err(SortError::Command(operation_limit()));
    }
    let mut output = Vec::with_capacity(output_len as usize);
    let mut reply_size = 16;
    for item in items.into_iter().skip(offset as usize).take(take as usize) {
        if options.get.is_empty() {
            reply_size += 16 + item.member.len();
            output.push(Some(item.member));
        } else {
            for pattern in &options.get {
                let value = sort_lookup(context, pattern, &item.member, &mut budget).await?;
                reply_size += 16 + value.as_ref().map_or(0, Bytes::len);
                output.push(value);
            }
        }
        if options.destination.is_none() && reply_size > work.reply_bytes {
            return Err(SortError::Command(reply_limit()));
        }
    }
    if let Some(destination) = options.destination {
        return Ok(store_sort(context, &destination, output).await?);
    }
    Ok(Reply::Array(output.into_iter().map(Reply::Bulk).collect()))
}

async fn sort_source(
    context: &Context<'_>,
    budget: &mut SortBudget,
) -> Result<Vec<SortItem>, SortError> {
    let Some(root) = context.live() else {
        return Ok(Vec::new());
    };
    let (generation, count, sorted_set) = match root.value {
        Value::List {
            generation,
            left,
            right,
        } => {
            let count = right - left + 1;
            budget.charge(count, 0)?;
            let mut items = Vec::with_capacity(count as usize);
            for rank in 0..count {
                let item = item_at(context, generation, left + rank).await?;
                budget.charge(0, item.len())?;
                items.push(SortItem::new(item));
            }
            return Ok(items);
        }
        Value::Set { generation, count } => (generation, count, false),
        Value::Zset { generation, count } => (generation, count, true),
        _ => return Err(SortError::Command(wrong_type())),
    };
    budget.charge(count as i64, 0)?;
    let mut scan = if sorted_set {
        context
            .txn
            .sorted_index(context.key, generation, false)
            .await?
    } else {
        context
            .txn
            .scan_hash_components(context.key, generation, None)
            .await?
    };
    let mut items = Vec::with_capacity(count as usize);
    for _ in 0..count {
        let (raw, _, value) = scan.next().await?.ok_or(StorageError::Format)?;
        if !value.is_empty() {
            return Err(StorageError::Format.into());
        }
        let member = if sorted_set {
            if raw.len() < 9 || raw[0] != b's' {
                return Err(StorageError::Format.into());
            }
            raw.slice(9..)
        } else {
            raw
        };
        budget.charge(0, member.len())?;
        items.push(SortItem::new(member));
    }
    if scan.next().await?.is_some() {
        return Err(StorageError::Format.into());
    }
    Ok(items)
}

async fn sort_lookup(
    context: &Context<'_>,
    pattern: &SortPattern,
    member: &Bytes,
    budget: &mut SortBudget,
) -> Result<Option<Bytes>, SortError> {
    let (prefix, suffix, field) = match pattern {
        SortPattern::Item => {
            budget.charge(0, member.len())?;
            return Ok(Some(member.clone()));
        }
        SortPattern::Literal => return Ok(None),
        SortPattern::Lookup {
            prefix,
            suffix,
            field,
        } => (prefix, suffix, field),
    };
    if field.as_ref().is_some_and(Bytes::is_empty) {
        return Ok(None);
    }
    let len = prefix.len() + member.len() + suffix.len();
    budget.charge(1, len + field.as_ref().map_or(0, Bytes::len))?;
    let mut key = Vec::with_capacity(len);
    key.extend_from_slice(prefix);
    key.extend_from_slice(member);
    key.extend_from_slice(suffix);
    let root = context.txn.load_live(&key, context.now).await?;
    let value = match (root.map(|root| root.value), field) {
        (Some(Value::String(value)), None) => Some(value),
        (
            Some(Value::Hash {
                generation,
                deadlines,
                ..
            }),
            Some(field),
        ) => {
            if deadlines
                .first_key_value()
                .is_some_and(|(deadline, _)| *deadline <= context.now)
            {
                budget.charge(2, 0)?;
                context
                    .txn
                    .get_live_hash_field(&key, generation, field, context.now)
                    .await?
            } else {
                budget.charge(1, 0)?;
                context.txn.get_field(&key, generation, field).await?
            }
        }
        _ => None,
    };
    if let Some(value) = &value {
        budget.charge(0, value.len())?;
    }
    Ok(value)
}

fn sort_score(value: &[u8]) -> Result<f64, SortError> {
    if value.is_empty() {
        return Ok(0.0);
    }
    let value = value.trim_ascii_start();
    parse_score(value)
        .ok()
        .filter(|score| !score.is_subnormal())
        .ok_or_else(|| {
            SortError::Command(Reply::error(
                "ERR One or more scores can't be converted into double",
            ))
        })
}

async fn store_sort(
    source: &Context<'_>,
    key: &[u8],
    output: Vec<Option<Bytes>>,
) -> Result<Reply, StorageError> {
    let destination = Context::load(source.txn, key, source.now).await?;
    let count = output.len() as i64;
    if count == 0 {
        if destination.live().is_some() {
            destination.replace(None)?;
        }
    } else {
        let generation = source.txn.allocate_generation().await?;
        for (position, item) in (0..).zip(output) {
            source
                .txn
                .put_field(key, generation, &index(position), item.unwrap_or_default())?;
        }
        let root = Root {
            deadline: None,
            value: Value::List {
                generation,
                left: 0,
                right: count - 1,
            },
        };
        // Replacing the whole value clears the old deadline, including when the source aliases it.
        source
            .txn
            .replace_root(key, destination.previous.as_ref(), Some(&root))?;
    }
    Ok(Reply::Integer(count))
}

fn list_position(raw: &[u8], lo: i64, count: i64) -> Result<Option<i64>, Reply> {
    let rank = integer(raw)?;
    let rank = if rank < 0 { count + rank } else { rank };
    Ok((0..count).contains(&rank).then(|| lo + rank))
}

fn insert_bounds(lo: i64, hi: i64, count: i64, slot: i64) -> Option<(i64, i64, bool)> {
    count.checked_add(1)?;
    let left = lo.checked_sub(1).map(|lo| (lo, hi, true));
    let right = hi.checked_add(1).map(|hi| (lo, hi, false));
    if slot <= count - slot {
        left.or(right)
    } else {
        right.or(left)
    }
}

async fn item_at(
    context: &Context<'_>,
    generation: u64,
    position: i64,
) -> Result<Bytes, StorageError> {
    context
        .txn
        .get_field(context.key, generation, &index(position))
        .await?
        .ok_or(StorageError::Format)
}

fn operation_limit() -> Reply {
    Reply::error("ERR Kvslate list operation exceeds its work limit")
}

fn list_key_bytes(key: &[u8]) -> usize {
    // Include the generation, epoch, position and binary escaping.
    40 + 2 * key.len()
}

fn position_limit() -> Reply {
    Reply::error("ERR Kvslate list position limit")
}

fn index(pos: i64) -> [u8; 8] {
    ((pos as u64) ^ (1u64 << 63)).to_be_bytes()
}

#[cfg(test)]
mod tests {
    use super::{ListSpan, insert_bounds, rotation_bounds};

    #[test]
    fn insertion_uses_the_other_end_at_a_position_boundary() {
        assert_eq!(
            insert_bounds(i64::MIN, i64::MIN + 1, 2, 0),
            Some((i64::MIN, i64::MIN + 2, false))
        );
        assert_eq!(
            insert_bounds(i64::MAX - 1, i64::MAX, 2, 2),
            Some((i64::MAX - 2, i64::MAX, true))
        );
        assert_eq!(insert_bounds(0, i64::MAX - 1, i64::MAX, 1), None);
    }

    #[tokio::test]
    async fn position_overflow_leaves_source_and_destination_untouched() {
        use slatedb::{Db, object_store::memory::InMemory};
        use std::sync::Arc;

        use super::{Bytes, Context, Value, WorkBudget, index, item_at, move_item, position_limit};
        use crate::storage::Txn;

        let db = Db::builder("list-position-overflow", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let txn = Txn::begin(&db).unwrap();
        for (key, lo) in [(&b"source"[..], 0), (&b"destination"[..], i64::MAX - 1)] {
            let context = Context::load(&txn, key, 0).await.unwrap();
            let generation = txn.allocate_generation().await.unwrap();
            txn.put_field(key, generation, &index(lo), Bytes::from_static(b"first"))
                .unwrap();
            txn.put_field(key, generation, &index(lo + 1), Bytes::from_static(b"last"))
                .unwrap();
            context
                .replace(Some(Value::List {
                    generation,
                    left: lo,
                    right: lo + 1,
                }))
                .unwrap();
        }
        txn.commit().await.unwrap();

        let txn = Txn::begin(&db).unwrap();
        let source = Context::load(&txn, b"source", 0).await.unwrap();
        let destination = Context::load(&txn, b"destination", 0).await.unwrap();
        let work = WorkBudget::default();
        for context in [&source, &destination] {
            let span = ListSpan::load(context).unwrap();
            assert_eq!(
                move_item(context, span, b"destination", true, false, &work)
                    .await
                    .unwrap(),
                position_limit(),
            );
            let generation = span.generation.unwrap();
            assert_eq!(
                item_at(context, generation, span.lo).await.unwrap(),
                b"first"[..]
            );
            assert_eq!(
                item_at(context, generation, span.hi).await.unwrap(),
                b"last"[..]
            );
        }
        assert!(txn.take_changes().is_empty());
        txn.commit().await.unwrap();
        db.close().await.unwrap();
    }

    #[test]
    fn rotation_at_a_position_boundary() {
        let left = ListSpan {
            generation: Some(1),
            lo: i64::MIN,
            hi: i64::MIN + 1,
        };
        let right = ListSpan {
            generation: Some(1),
            lo: i64::MAX - 1,
            hi: i64::MAX,
        };
        assert_eq!(rotation_bounds(left, false, true), None);
        assert_eq!(rotation_bounds(right, true, false), None);
        assert_eq!(rotation_bounds(left, true, true), Some((left.lo, left.hi)));
        assert_eq!(
            rotation_bounds(right, false, true),
            Some((i64::MAX - 2, i64::MAX - 1))
        );
        assert_eq!(
            rotation_bounds(
                ListSpan {
                    lo: i64::MAX,
                    ..right
                },
                true,
                false
            ),
            Some((i64::MAX, i64::MAX))
        );
        assert_eq!(right.extend(false, 1), None);
    }

    #[tokio::test]
    async fn reverse_position_at_the_minimum_list_index() {
        use super::{Bytes, Context, List, Reply, Scope, Txn, Value, WorkBudget, evaluate, index};
        use slatedb::{Db, object_store::memory::InMemory};
        use std::sync::Arc;

        let db = Db::builder("list-min-position", Arc::new(InMemory::new()))
            .build()
            .await
            .unwrap();
        let txn = Txn::begin(&db).unwrap();
        let key = b"list";
        let generation = txn.allocate_generation().await.unwrap();
        let value = Bytes::from_static(b"value");
        txn.put_field(key, generation, &index(i64::MIN), value.clone())
            .unwrap();
        Context::load(&txn, key, 0)
            .await
            .unwrap()
            .replace(Some(Value::List {
                generation,
                left: i64::MIN,
                right: i64::MIN,
            }))
            .unwrap();
        let context = Context::load(&txn, key, 0).await.unwrap();
        let command = List::Position {
            value,
            rank: -1,
            count: None,
            max_len: 0,
        };
        let reply = evaluate(context, Scope::DEFAULT, command, &mut WorkBudget::default())
            .await
            .unwrap()
            .into_reply();
        assert_eq!(reply, Reply::Integer(0));
        drop(txn);
        db.close().await.unwrap();
    }
}
