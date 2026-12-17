use bytes::Bytes;
use std::collections::BTreeMap;
use std::hash::{BuildHasher, RandomState};
use std::ops::{Bound, RangeBounds};

use crate::command::zsets::{
    AddOptions, Aggregate, Algebra, AlgebraOutput, Area, Coordinates, Geo, GeoSearch,
    LATITUDE_LIMIT, Operation, Origin, RangeMode, Selection, SortedSet, ValueRange,
};

use super::{Context, add_count, ranks};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::Reply;
use crate::storage::{Components, Root, StorageError, Txn, Value};

pub(super) async fn evaluate(
    context: Context<'_>,
    _scope: Scope,
    command: SortedSet,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    if let SortedSet::Algebra(command) = command {
        return algebra(&context, command, work).await.map(Effects::from);
    }
    let (generation, count) = match context.live().map(|root| &root.value) {
        Some(Value::Zset { generation, count }) => (Some(*generation), *count),
        Some(_) => return Ok(wrong_type().into()),
        None => (None, 0),
    };
    let key = context.key;
    let txn = context.txn;
    Ok(match command {
        SortedSet::Algebra(_) => unreachable!(),
        SortedSet::Geo(command) => geo(&context, generation, count, command, work).await?,
        SortedSet::Add(options, members) => {
            add(&context, generation, count, options, members).await?
        }
        SortedSet::Rank {
            member,
            reverse,
            score,
        } => rank(txn, key, generation, &member, reverse, score, work).await?,
        SortedSet::Scores(members) => {
            let mut replies = Vec::with_capacity(members.len());
            for member in members {
                let score = match generation {
                    Some(generation) => lookup(txn, key, generation, &member_key(&member)).await?,
                    None => None,
                };
                replies.push(score.map_or(Reply::Bulk(None), Reply::Score));
            }
            let reply = Reply::Array(replies);
            if reply.encoded_upper_bound() > work.reply_bytes {
                reply_limit()
            } else {
                reply
            }
        }
        SortedSet::Random {
            count: requested,
            scores,
        } => match generation {
            Some(generation) => {
                random(txn, key, generation, count, requested, scores, work).await?
            }
            None if requested.is_some() => Reply::Array(vec![]),
            None => Reply::Bulk(None),
        },
        SortedSet::CountRange(range) => match generation {
            Some(generation) => count_range(txn, key, generation, range, work).await?,
            None => Reply::Integer(0),
        },
        SortedSet::Remove(members) => {
            let Some(generation) = generation else {
                return Ok(Reply::Integer(0).into());
            };
            let mut removed = 0;
            for member in members {
                let member_key = member_key(&member);
                if let Some(old) = lookup(txn, key, generation, &member_key).await? {
                    txn.delete_field(key, generation, &member_key)?;
                    txn.delete_field(key, generation, &index(old, &member))?;
                    removed += 1;
                }
            }
            if removed > 0 {
                let count = count.checked_sub(removed).ok_or(StorageError::Format)?;
                context.replace((count > 0).then_some(Value::Zset { generation, count }))?;
            }
            Reply::Integer(removed as i64)
        }
        SortedSet::Score(member) => {
            let Some(generation) = generation else {
                return Ok(Reply::Bulk(None).into());
            };
            lookup(txn, key, generation, &member_key(&member))
                .await?
                .map_or(Reply::Bulk(None), Reply::Score)
        }
        SortedSet::Count => Reply::Integer(count as i64),
        SortedSet::Range(selection, scores) => {
            let Some(items) = select(&context, generation, count, selection, work).await? else {
                return Ok(reply_limit().into());
            };
            let reply = scored_reply(
                items
                    .into_iter()
                    .map(|(m, s)| (Reply::bulk(m), s))
                    .collect(),
                scores,
            );
            if reply.encoded_upper_bound() > work.reply_bytes {
                reply_limit()
            } else {
                reply
            }
        }
        SortedSet::Pop {
            reverse,
            count: requested,
        } => match generation {
            Some(generation) => {
                if requested.is_some_and(|n| n < 0) {
                    return Ok(Reply::error("ERR value is out of range, must be positive").into());
                }
                let shape = if requested.is_some() {
                    PopShape::Counted
                } else {
                    PopShape::Single
                };
                pop(
                    &context,
                    generation,
                    count,
                    reverse,
                    requested.unwrap_or(1),
                    shape,
                    work,
                )
                .await?
            }
            None => Reply::Array(vec![]),
        },
        SortedSet::MultiPop {
            rest,
            reverse,
            count: requested,
        } => {
            if let Some(generation) = generation {
                pop(
                    &context,
                    generation,
                    count,
                    reverse,
                    requested,
                    PopShape::Multi,
                    work,
                )
                .await?
            } else {
                let mut reply = Reply::NullArray;
                for key in rest {
                    let source = Context::load(txn, &key, context.now).await?;
                    match source.live().map(|root| &root.value) {
                        Some(Value::Zset { generation, count }) => {
                            reply = pop(
                                &source,
                                *generation,
                                *count,
                                reverse,
                                requested,
                                PopShape::Multi,
                                work,
                            )
                            .await?;
                            break;
                        }
                        Some(_) => {
                            reply = wrong_type();
                            break;
                        }
                        None => {}
                    }
                }
                reply
            }
        }
        SortedSet::RemoveRange(selection) => {
            let Some(generation) = generation else {
                return Ok(Reply::Integer(0).into());
            };
            let Some(items) = select(&context, Some(generation), count, selection, work).await?
            else {
                return Ok(reply_limit().into());
            };
            remove_selection(&context, generation, count, &items, work)?
        }
        SortedSet::RangeStore { dest, selection } => {
            let Some(items) = select(&context, generation, count, selection, work).await? else {
                return Ok(reply_limit().into());
            };
            store(&context, &dest, items, work).await?
        }
    }
    .into())
}

async fn add(
    context: &Context<'_>,
    mut generation: Option<u64>,
    count: u64,
    options: AddOptions,
    members: Vec<(f64, Bytes)>,
) -> Result<Reply, StorageError> {
    let key = context.key;
    let txn = context.txn;
    let mut added = 0;
    let mut changed = 0;
    let mut increment = Reply::Bulk(None);
    for (mut score, member) in members {
        let field = member_key(&member);
        let old = match generation {
            Some(generation) => lookup(txn, key, generation, &field).await?,
            None => None,
        };
        if let Some(old) = old {
            if options.nx {
                continue;
            }
            if options.incr {
                score += old;
                if score.is_nan() {
                    return Ok(Reply::error("ERR resulting score is not a number (NaN)"));
                }
                if score == 0.0 {
                    score = 0.0;
                }
            }
            if options.gt && score <= old || options.lt && score >= old {
                continue;
            }
            increment = Reply::Score(score);
            if score == old {
                continue;
            }
        } else {
            if options.xx {
                continue;
            }
            added += 1;
            increment = Reply::Score(score);
        }
        let current = context.generation(generation).await?;
        generation = Some(current);
        if let Some(old) = old {
            txn.delete_field(key, current, &index(old, &member))?;
        }
        put_member(txn, key, current, &member, score)?;
        changed += 1;
    }
    if changed > 0 {
        context.replace(Some(Value::Zset {
            generation: generation.unwrap(),
            count: add_count(count, added)?,
        }))?;
    }
    Ok(if options.incr {
        increment
    } else if options.ch {
        Reply::Integer(changed)
    } else {
        Reply::Integer(added as i64)
    })
}

fn put_member(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    member: &[u8],
    score: f64,
) -> Result<(), StorageError> {
    txn.put_field(
        key,
        generation,
        &member_key(member),
        score.to_be_bytes().to_vec().into(),
    )?;
    txn.put_field(key, generation, &index(score, member), Bytes::new())
}

async fn next_score(rows: &mut Components) -> Result<Option<(Bytes, f64)>, StorageError> {
    let Some((index, _, value)) = rows.next().await? else {
        return Ok(None);
    };
    if !value.is_empty() || index.first() != Some(&b's') || index.len() < 9 {
        return Err(StorageError::Format);
    }
    let score = from_ordered(u64::from_be_bytes(index[1..9].try_into().unwrap()));
    if score.is_nan() {
        return Err(StorageError::Format);
    }
    Ok(Some((index.slice(9..), score)))
}

async fn rank(
    txn: &Txn,
    key: &[u8],
    generation: Option<u64>,
    member: &[u8],
    reverse: bool,
    with_score: bool,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let missing = if with_score {
        Reply::NullArray
    } else {
        Reply::Bulk(None)
    };
    let Some(generation) = generation else {
        return Ok(missing);
    };
    if lookup(txn, key, generation, &member_key(member))
        .await?
        .is_none()
    {
        return Ok(missing);
    }
    let mut rows = txn.sorted_index(key, generation, reverse).await?;
    for rank in 0..work.rows {
        let Some((name, score)) = next_score(&mut rows).await? else {
            return Err(StorageError::Format);
        };
        if name == member {
            let rank = Reply::Integer(rank);
            return Ok(if with_score {
                Reply::Array(vec![rank, Reply::Score(score)])
            } else {
                rank
            });
        }
    }
    Ok(reply_limit())
}

fn beyond<T: PartialOrd>(bound: &Bound<T>, value: &T) -> bool {
    match bound {
        Bound::Included(max) => value > max,
        Bound::Excluded(max) => value >= max,
        Bound::Unbounded => false,
    }
}

async fn count_range(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    range: ValueRange,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let mut count = 0;
    match range {
        ValueRange::Score(bounds) if !bounds.is_empty() => {
            let mut rows = txn.sorted_index(key, generation, false).await?;
            for i in 0..=work.rows {
                let Some((_, score)) = next_score(&mut rows).await? else {
                    break;
                };
                if beyond(&bounds.max, &score) {
                    break;
                }
                if i == work.rows {
                    return Ok(reply_limit());
                }
                count += i64::from(bounds.contains(&score));
            }
        }
        ValueRange::Lex(Some(bounds)) if !bounds.is_empty() => {
            let mut rows = txn.scan_sorted_members(key, generation, None).await?;
            for i in 0..=work.rows {
                let Some((member, _, _)) = rows.next().await? else {
                    break;
                };
                if beyond(&bounds.max, &member) {
                    break;
                }
                if i == work.rows {
                    return Ok(reply_limit());
                }
                count += i64::from(bounds.contains(&member));
            }
        }
        ValueRange::Score(_) | ValueRange::Lex(_) => {}
    }
    Ok(Reply::Integer(count))
}

async fn random(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    cardinality: u64,
    count: Option<i64>,
    scores: bool,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let requested = count.unwrap_or(1);
    if requested == 0 {
        return Ok(Reply::Array(vec![]));
    }
    let repeats = requested < 0;
    let take = if repeats {
        requested.unsigned_abs()
    } else {
        (requested as u64).min(cardinality)
    };
    if cardinality > work.rows as u64 || take > work.rows as u64 {
        return Ok(reply_limit());
    }
    let mut rows = txn.scan_sorted_members(key, generation, None).await?;
    let mut pool = Vec::new();
    let mut bytes = 0;
    while let Some((member, _, value)) = rows.next().await? {
        bytes += member.len() + std::mem::size_of::<(Bytes, f64)>();
        if bytes > work.temporary_bytes {
            return Ok(reply_limit());
        }
        pool.push((member, decode_score(&value)?));
        if pool.len() > cardinality as usize {
            return Err(StorageError::Format);
        }
    }
    if pool.len() != cardinality as usize {
        return Err(StorageError::Format);
    }

    let rng = RandomState::new();
    let mut draws = 0u64;
    let mut sample = |len: usize| {
        let len = len as u64;
        let end = u64::MAX - u64::MAX % len;
        loop {
            draws += 1;
            let r = rng.hash_one(draws);
            if r < end {
                return (r % len) as usize;
            }
        }
    };
    if count.is_none() {
        return Ok(Reply::bulk(pool.swap_remove(sample(pool.len())).0));
    }
    let mut chosen = Vec::with_capacity(take as usize);
    let mut size = 16;
    for _ in 0..take {
        let index = sample(pool.len());
        let (member, score) = if repeats {
            pool[index].clone()
        } else {
            pool.swap_remove(index)
        };
        size += 16 + member.len() + if scores { 368 } else { 0 };
        if size > work.reply_bytes {
            return Ok(reply_limit());
        }
        chosen.push((Reply::bulk(member), score));
    }
    Ok(scored_reply(chosen, scores))
}

fn scored_reply(items: Vec<(Reply, f64)>, scores: bool) -> Reply {
    if scores {
        Reply::ScoredArray(items)
    } else {
        Reply::Array(items.into_iter().map(|(member, _)| member).collect())
    }
}

type Items = Vec<(Bytes, f64)>;

async fn select(
    context: &Context<'_>,
    generation: Option<u64>,
    cardinality: u64,
    selection: Selection,
    work: &WorkBudget,
) -> Result<Option<Items>, StorageError> {
    let Some(generation) = generation else {
        return Ok(Some(vec![]));
    };
    let Selection {
        mode,
        reverse,
        offset,
        limit,
    } = selection;
    let offset = usize::try_from(offset).unwrap_or(usize::MAX);
    let limit = usize::try_from(limit).unwrap_or(usize::MAX);
    let txn = context.txn;
    let key = context.key;
    let mut items = Vec::new();
    let mut bytes = 0;
    let mut retain = |member: Bytes, score: f64| {
        bytes += member.len() + std::mem::size_of::<(Bytes, f64)>();
        if bytes > work.temporary_bytes {
            return false;
        }
        items.push((member, score));
        true
    };
    if let RangeMode::Rank(start, end) = mode {
        let range = ranks(start, end, cardinality as i64);
        if range.end > work.rows {
            return Ok(None);
        }
        let mut rows = txn.sorted_index(key, generation, reverse).await?;
        for rank in 0..range.end {
            let Some((member, score)) = next_score(&mut rows).await? else {
                return Err(StorageError::Format);
            };
            if rank >= range.start && !retain(member, score) {
                return Ok(None);
            }
        }
        return Ok(Some(items));
    }

    if offset >= cardinality as usize || limit == 0 {
        return Ok(Some(items));
    }
    let RangeMode::Value(range) = mode else {
        unreachable!()
    };
    let mut matched = 0;
    match range {
        ValueRange::Score(bounds) if !bounds.is_empty() => {
            let mut rows = txn.sorted_index(key, generation, reverse).await?;
            for examined in 0..=work.rows {
                let Some((member, score)) = next_score(&mut rows).await? else {
                    break;
                };
                if if reverse {
                    below(&bounds.min, &score)
                } else {
                    beyond(&bounds.max, &score)
                } {
                    break;
                }
                if examined == work.rows {
                    return Ok(None);
                }
                if bounds.contains(&score) {
                    matched += 1;
                    if matched > offset && !retain(member, score) {
                        return Ok(None);
                    }
                    if matched.saturating_sub(offset) == limit {
                        break;
                    }
                }
            }
        }
        ValueRange::Lex(Some(bounds)) if !bounds.is_empty() => {
            let mut rows = txn.scan_sorted_members(key, generation, None).await?;
            for examined in 0..=work.rows {
                let Some((member, _, score)) = rows.next().await? else {
                    break;
                };
                if beyond(&bounds.max, &member) {
                    break;
                }
                if examined == work.rows {
                    return Ok(None);
                }
                if bounds.contains(&member) {
                    matched += 1;
                    // The member cursor walks forward. Reverse windows are applied after collection.
                    if (reverse || matched > offset) && !retain(member, decode_score(&score)?) {
                        return Ok(None);
                    }
                    if !reverse && matched.saturating_sub(offset) == limit {
                        break;
                    }
                }
            }
            if reverse {
                items.reverse();
                items.drain(..offset.min(items.len()));
                items.truncate(limit);
            }
        }
        ValueRange::Score(_) | ValueRange::Lex(_) => {}
    }
    Ok(Some(items))
}

fn below<T: PartialOrd>(bound: &Bound<T>, value: &T) -> bool {
    match bound {
        Bound::Included(min) => value < min,
        Bound::Excluded(min) => value <= min,
        Bound::Unbounded => false,
    }
}

enum PopShape {
    Single,
    Counted,
    Multi,
    BlockingSingle,
}

pub(crate) async fn blocking_pop(
    txn: &Txn,
    now: i64,
    work: &WorkBudget,
    keys: &[Bytes],
    reverse: bool,
    requested: Option<i64>,
) -> Result<Reply, StorageError> {
    for key in keys {
        let source = Context::load(txn, key, now).await?;
        match source.live().map(|root| &root.value) {
            Some(Value::Zset { generation, count }) => {
                let shape = if requested.is_some() {
                    PopShape::Multi
                } else {
                    PopShape::BlockingSingle
                };
                return pop(
                    &source,
                    *generation,
                    *count,
                    reverse,
                    requested.unwrap_or(1),
                    shape,
                    work,
                )
                .await;
            }
            Some(_) => return Ok(wrong_type()),
            None => {}
        }
    }
    Ok(Reply::NullArray)
}

async fn pop(
    context: &Context<'_>,
    generation: u64,
    cardinality: u64,
    reverse: bool,
    requested: i64,
    shape: PopShape,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    if requested == 0 {
        return Ok(Reply::Array(vec![]));
    }
    let selection = Selection {
        mode: RangeMode::Rank(0, requested - 1),
        reverse,
        offset: 0,
        limit: -1,
    };
    let Some(items) = select(context, Some(generation), cardinality, selection, work).await? else {
        return Ok(reply_limit());
    };
    if items.len() > work.mutations as usize {
        return Ok(reply_limit());
    }
    let pair = |member: &Bytes, score| {
        Reply::Array(vec![Reply::bulk(member.clone()), Reply::Score(score)])
    };
    let reply = match shape {
        PopShape::Single => {
            let (member, score) = items.first().ok_or(StorageError::Format)?;
            pair(member, *score)
        }
        PopShape::BlockingSingle => {
            let (member, score) = items.first().ok_or(StorageError::Format)?;
            Reply::Array(vec![
                Reply::bulk(Bytes::copy_from_slice(context.key)),
                Reply::bulk(member.clone()),
                Reply::Score(*score),
            ])
        }
        PopShape::Counted => Reply::ScoredArray(
            items
                .iter()
                .map(|(m, s)| (Reply::bulk(m.clone()), *s))
                .collect(),
        ),
        PopShape::Multi => Reply::Array(vec![
            Reply::bulk(Bytes::copy_from_slice(context.key)),
            Reply::Array(
                items
                    .iter()
                    .map(|(member, score)| pair(member, *score))
                    .collect(),
            ),
        ]),
    };
    if reply.encoded_upper_bound() > work.reply_bytes {
        return Ok(reply_limit());
    }
    match remove_selection(context, generation, cardinality, &items, work)? {
        error @ Reply::Error(_) => Ok(error),
        _ => Ok(reply),
    }
}

fn remove_selection(
    context: &Context<'_>,
    generation: u64,
    cardinality: u64,
    items: &[(Bytes, f64)],
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let removed = items.len() as i64;
    if !index_writes_fit(context.key, items, work) {
        return Ok(reply_limit());
    }
    if removed != 0 {
        let count = cardinality
            .checked_sub(removed as u64)
            .ok_or(StorageError::Format)?;
        for (member, score) in items {
            context
                .txn
                .delete_field(context.key, generation, &member_key(member))?;
            context
                .txn
                .delete_field(context.key, generation, &index(*score, member))?;
        }
        context.replace((count > 0).then_some(Value::Zset { generation, count }))?;
    }
    Ok(Reply::Integer(removed))
}

async fn store(
    context: &Context<'_>,
    dest: &[u8],
    items: Items,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let count = items.len() as u64;
    if !index_writes_fit(dest, &items, work) {
        return Ok(reply_limit());
    }
    let txn = context.txn;
    let previous = txn.get_root(dest).await?;
    let root = if items.is_empty() {
        None
    } else {
        let generation = txn.allocate_generation().await?;
        for (member, score) in items {
            put_member(txn, dest, generation, &member, score)?;
        }
        Some(Root {
            deadline: None,
            value: Value::Zset { generation, count },
        })
    };
    txn.replace_root(dest, previous.as_ref(), root.as_ref())?;
    Ok(Reply::Integer(count as i64))
}

fn index_writes_fit(key: &[u8], items: &[(Bytes, f64)], work: &WorkBudget) -> bool {
    // Each member uses two keys that include the escaped parent and member.
    let escaped = |bytes: &[u8]| bytes.len() + bytes.iter().filter(|&&byte| byte == 0).count();
    let prefix = 96 + 2 * escaped(key);
    items.len() <= work.mutations as usize
        && items
            .iter()
            .map(|(member, _)| prefix + 2 * escaped(member))
            .sum::<usize>()
            <= 2 * work.temporary_bytes
}

struct Input {
    key: Bytes,
    generation: u64,
    count: u64,
    plain_set: bool,
    weight: f64,
}

impl Input {
    async fn members(&self, txn: &Txn) -> Result<Components, StorageError> {
        if self.plain_set {
            txn.scan_hash_components(&self.key, self.generation, None)
                .await
        } else {
            txn.scan_sorted_members(&self.key, self.generation, None)
                .await
        }
    }

    fn score(&self, raw: &[u8]) -> Result<f64, StorageError> {
        if self.plain_set {
            if !raw.is_empty() {
                return Err(StorageError::Format);
            }
            Ok(1.0)
        } else {
            decode_score(raw)
        }
    }

    async fn probe(&self, txn: &Txn, member: &[u8]) -> Result<Option<f64>, StorageError> {
        let score = if self.plain_set {
            txn.get_field(&self.key, self.generation, member)
                .await?
                .map(|_| 1.0)
        } else {
            lookup(txn, &self.key, self.generation, &member_key(member)).await?
        };
        Ok(score.map(|s| s * self.weight))
    }
}

impl Aggregate {
    fn combine(&self, left: f64, right: f64) -> f64 {
        match self {
            Self::Sum => valid_score(left + right),
            Self::Min => valid_score(left.min(right)),
            Self::Max => valid_score(left.max(right)),
        }
    }
}

fn valid_score(score: f64) -> f64 {
    if score.is_nan() || score == 0.0 {
        0.0
    } else {
        score
    }
}

async fn algebra(
    context: &Context<'_>,
    Algebra {
        keys,
        agg,
        operation,
        output,
    }: Algebra,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let txn = context.txn;
    let mut inputs = Vec::with_capacity(keys.len());
    let mut missing = false;
    for (i, (key, weight)) in keys.into_iter().enumerate() {
        let root = if i == 0 {
            context.live().cloned()
        } else {
            txn.load_live(&key, context.now).await?
        };
        let (generation, count, plain_set) = match root.map(|root| root.value) {
            Some(Value::Zset { generation, count }) => (generation, count, false),
            Some(Value::Set { generation, count }) => (generation, count, true),
            Some(_) => return Ok(wrong_type()),
            None => {
                if i == 0 && operation == Operation::Difference || operation == Operation::Intersect
                {
                    missing = true;
                }
                continue;
            }
        };
        inputs.push(Input {
            key,
            generation,
            count,
            plain_set,
            weight,
        });
    }
    if missing || inputs.is_empty() {
        return finish_algebra(context, output, vec![], work).await;
    }
    if operation != Operation::Difference {
        inputs.sort_by_key(|input| input.count);
    }
    let mut bytes = 0usize;
    let mut rows_left = work.rows;
    let mut admit = |member: &Bytes| {
        // Allow for a map slot as well as the retained member bytes.
        bytes += member.len() + 64;
        bytes <= work.temporary_bytes
    };
    let mut results = Vec::new();
    if operation == Operation::Union {
        let mut union = BTreeMap::new();
        for input in inputs {
            if input.count > rows_left as u64 {
                return Ok(reply_limit());
            }
            rows_left -= input.count as i64;
            let mut rows = input.members(txn).await?;
            for _ in 0..input.count {
                let Some((member, _, raw)) = rows.next().await? else {
                    return Err(StorageError::Format);
                };
                let score = valid_score(input.score(&raw)? * input.weight);
                use std::collections::btree_map::Entry;
                match union.entry(member) {
                    Entry::Occupied(mut entry) => {
                        *entry.get_mut() = agg.combine(*entry.get(), score)
                    }
                    Entry::Vacant(entry) => {
                        if !admit(entry.key()) {
                            return Ok(reply_limit());
                        }
                        entry.insert(score);
                    }
                }
            }
        }
        results.extend(union);
    } else {
        let (first, rest) = inputs.split_first().unwrap();
        let limit = match output {
            AlgebraOutput::Cardinality(n) => Some(n),
            _ => None,
        };
        let mut matching = 0;
        let mut rows = first.members(txn).await?;
        'candidate: for _ in 0..first.count {
            rows_left -= 1;
            if rows_left < 0 {
                return Ok(reply_limit());
            }
            let Some((member, _, raw)) = rows.next().await? else {
                return Err(StorageError::Format);
            };
            let mut score = valid_score(first.score(&raw)? * first.weight);
            for input in rest {
                rows_left -= 1;
                if rows_left < 0 {
                    return Ok(reply_limit());
                }
                match (operation, input.probe(txn, &member).await?) {
                    (Operation::Intersect, Some(other)) => score = agg.combine(score, other),
                    (Operation::Difference, None) => {}
                    _ => continue 'candidate,
                }
            }
            if let Some(limit) = limit {
                matching += 1;
                if matching == limit {
                    break;
                }
            } else {
                if !admit(&member) {
                    return Ok(reply_limit());
                }
                results.push((member, score));
            }
        }
        if limit.is_some() {
            return Ok(Reply::Integer(matching as i64));
        }
    }
    finish_algebra(context, output, results, work).await
}

async fn finish_algebra(
    context: &Context<'_>,
    output: AlgebraOutput,
    mut items: Items,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    match output {
        AlgebraOutput::Cardinality(_) => Ok(Reply::Integer(0)),
        AlgebraOutput::Store(dest) => store(context, &dest, items, work).await,
        AlgebraOutput::Members { scores } => {
            items.sort_unstable_by(|(m1, s1), (m2, s2)| s1.total_cmp(s2).then_with(|| m1.cmp(m2)));
            let reply = scored_reply(
                items
                    .into_iter()
                    .map(|(member, score)| (Reply::bulk(member), score))
                    .collect(),
                scores,
            );
            Ok(if reply.encoded_upper_bound() > work.reply_bytes {
                reply_limit()
            } else {
                reply
            })
        }
    }
}

async fn lookup(
    txn: &Txn,
    key: &[u8],
    generation: u64,
    field: &[u8],
) -> Result<Option<f64>, StorageError> {
    txn.get_field(key, generation, field)
        .await?
        .map(|bytes| decode_score(&bytes))
        .transpose()
}

pub(crate) fn decode_score(bytes: &[u8]) -> Result<f64, StorageError> {
    let bits = bytes.try_into().map_err(|_| StorageError::Format)?;
    let score = f64::from_be_bytes(bits);
    if score.is_nan() {
        return Err(StorageError::Format);
    }
    Ok(score)
}

pub(crate) fn member_key(member: &[u8]) -> Vec<u8> {
    let mut field = Vec::with_capacity(member.len() + 1);
    field.push(b'm');
    field.extend_from_slice(member);
    field
}

pub(crate) fn index(score: f64, member: &[u8]) -> Vec<u8> {
    let mut field = Vec::with_capacity(member.len() + 9);
    field.push(b's');
    let bits = score.to_bits();
    let ordered = if score < 0.0 { !bits } else { bits ^ (1 << 63) };
    field.extend_from_slice(&ordered.to_be_bytes());
    field.extend_from_slice(member);
    field
}

fn from_ordered(ordered: u64) -> f64 {
    f64::from_bits(if ordered >> 63 == 0 {
        !ordered
    } else {
        ordered ^ (1 << 63)
    })
}

const GEO_GRID: f64 = (1u32 << 26) as f64;
const GEO_MAX_BITS: u64 = (1 << 53) | (1 << 52);
const EARTH_RADIUS: f64 = 6_372_797.560_856;

fn geo_bits(point: Coordinates, latitude_limit: f64) -> u64 {
    let x = ((point.longitude + 180.0) / 360.0 * GEO_GRID) as u32;
    let y = ((point.latitude + latitude_limit) / (2.0 * latitude_limit) * GEO_GRID) as u32;
    let mut bits = 0;
    // Include bit 26 so the inclusive north and east boundaries encode like the references.
    for i in 0..=26 {
        bits |= u64::from((y >> i) & 1) << (2 * i);
        bits |= u64::from((x >> i) & 1) << (2 * i + 1);
    }
    bits
}

fn geo_position(score: f64) -> Option<Coordinates> {
    if !(0.0..=GEO_MAX_BITS as f64).contains(&score) {
        return None;
    }
    let bits = score as u64;
    let x = geo_coordinate(bits >> 1, 180.0);
    let y = geo_coordinate(bits, LATITUDE_LIMIT);
    Some(Coordinates {
        longitude: x,
        latitude: y,
    })
}

fn geo_coordinate(bits: u64, limit: f64) -> f64 {
    let mut cell = 0u32;
    for i in 0..=26 {
        cell |= (((bits >> (2 * i)) & 1) as u32) << i;
    }
    let edge = |index| -limit + (f64::from(index) / GEO_GRID) * (2.0 * limit);
    ((edge(cell) + edge(cell + 1)) / 2.0).clamp(-limit, limit)
}

fn geo_hash(point: Coordinates) -> Reply {
    const ALPHABET: &[u8] = b"0123456789bcdefghjkmnpqrstuvwxyz";
    let bits = geo_bits(point, 90.0);
    let mut hash = b"00000000000".to_vec();
    for (i, byte) in hash[..10].iter_mut().enumerate() {
        *byte = ALPHABET[((bits >> (47 - 5 * i)) & 31) as usize];
    }
    Reply::bulk(hash)
}

fn latitude_distance(a: f64, b: f64) -> f64 {
    EARTH_RADIUS * (a.to_radians() - b.to_radians()).abs()
}

fn geo_distance(a: Coordinates, b: Coordinates) -> f64 {
    let lon = ((b.longitude.to_radians() - a.longitude.to_radians()) / 2.0).sin();
    if lon == 0.0 {
        return latitude_distance(a.latitude, b.latitude);
    }
    let (lat_a, lat_b) = (a.latitude.to_radians(), b.latitude.to_radians());
    let lat = ((lat_b - lat_a) / 2.0).sin();
    let haversine = lat * lat + lat_a.cos() * lat_b.cos() * lon * lon;
    2.0 * EARTH_RADIUS * haversine.clamp(0.0, 1.0).sqrt().asin()
}

async fn find_position(
    context: &Context<'_>,
    generation: Option<u64>,
    member: &[u8],
) -> Result<Option<Coordinates>, StorageError> {
    let Some(generation) = generation else {
        return Ok(None);
    };
    Ok(
        lookup(context.txn, context.key, generation, &member_key(member))
            .await?
            .and_then(geo_position),
    )
}

fn position_reply(point: Coordinates) -> Reply {
    Reply::Array(vec![
        Reply::Score(point.longitude),
        Reply::Score(point.latitude),
    ])
}

fn distance_reply(distance: f64) -> Reply {
    Reply::bulk(format!("{distance:.4}"))
}

async fn geo(
    context: &Context<'_>,
    generation: Option<u64>,
    cardinality: u64,
    command: Geo,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    match command {
        Geo::Add(options, members) => {
            let members = members
                .into_iter()
                .map(|(point, member)| (geo_bits(point, LATITUDE_LIMIT) as f64, member))
                .collect();
            add(context, generation, cardinality, options, members).await
        }
        Geo::Positions(members, hash) => {
            let mut positions = Vec::with_capacity(members.len());
            for member in members {
                let point = find_position(context, generation, &member).await?;
                positions.push(if hash {
                    point.map_or(Reply::Bulk(None), geo_hash)
                } else {
                    point.map_or(Reply::NullArray, position_reply)
                });
            }
            Ok(Reply::Array(positions))
        }
        Geo::Distance(first, second, meters_per_unit) => {
            let Some(first) = find_position(context, generation, &first).await? else {
                return Ok(Reply::Bulk(None));
            };
            let Some(second) = find_position(context, generation, &second).await? else {
                return Ok(Reply::Bulk(None));
            };
            Ok(distance_reply(
                geo_distance(first, second) / meters_per_unit,
            ))
        }
        Geo::Search(search) => geo_search(context, generation, search, work).await,
    }
}

async fn geo_search(
    context: &Context<'_>,
    generation: Option<u64>,
    search: GeoSearch,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let Some(generation) = generation else {
        return match search.store {
            Some(dest) => store(context, &dest, vec![], work).await,
            None => Ok(Reply::Array(vec![])),
        };
    };
    let origin = match &search.origin {
        Origin::Position(point) => *point,
        Origin::Member(member) => {
            let Some(point) = find_position(context, Some(generation), member).await? else {
                return Ok(Reply::error("ERR could not decode requested zset member"));
            };
            point
        }
    };
    let mut rows = context
        .txn
        .sorted_index(context.key, generation, false)
        .await?;
    let mut matches = Vec::new();
    let mut bytes = 0;
    let count = search.count.unwrap_or(usize::MAX);
    for examined in 0..=work.rows {
        let Some((member, score)) = next_score(&mut rows).await? else {
            break;
        };
        if examined == work.rows {
            return Ok(reply_limit());
        }
        let Some(point) = geo_position(score) else {
            continue;
        };
        if let Area::Box { width, height } = search.area {
            if latitude_distance(origin.latitude, point.latitude)
                > height * search.meters_per_unit / 2.0
            {
                continue;
            }
            let lateral = Coordinates {
                longitude: origin.longitude,
                latitude: point.latitude,
            };
            if geo_distance(lateral, point) > width * search.meters_per_unit / 2.0 {
                continue;
            }
        }
        let meters = geo_distance(origin, point);
        if matches!(search.area, Area::Radius(radius) if meters > radius * search.meters_per_unit) {
            continue;
        }
        let distance = meters / search.meters_per_unit;
        bytes += member.len() + std::mem::size_of::<(Bytes, f64, Coordinates, f64)>();
        if bytes > work.temporary_bytes {
            return Ok(reply_limit());
        }
        matches.push((member, score, point, distance));
        if search.any && matches.len() == count {
            break;
        }
    }
    if let Some(desc) = search
        .descending
        .or(search.count.filter(|_| !search.any).map(|_| false))
    {
        matches.sort_by(|a, b| {
            if desc {
                b.3.total_cmp(&a.3)
            } else {
                a.3.total_cmp(&b.3)
            }
        });
    }
    matches.truncate(count);

    if let Some(dest) = search.store {
        let items = matches
            .into_iter()
            .map(|(member, score, _, distance)| {
                (
                    member,
                    if search.store_distance {
                        distance
                    } else {
                        score.trunc()
                    },
                )
            })
            .collect();
        return store(context, &dest, items, work).await;
    }
    let mut items = Vec::with_capacity(matches.len());
    let mut size = 16;
    for (member, score, point, distance) in matches {
        let member = Reply::bulk(member);
        let item = if search.with_distance || search.with_hash || search.with_coordinates {
            let mut fields = vec![member];
            if search.with_distance {
                fields.push(distance_reply(distance));
            }
            if search.with_hash {
                fields.push(Reply::Integer(score as i64));
            }
            if search.with_coordinates {
                fields.push(position_reply(point));
            }
            Reply::Array(fields)
        } else {
            member
        };
        size += item.encoded_upper_bound();
        if size > work.reply_bytes {
            return Ok(reply_limit());
        }
        items.push(item);
    }
    Ok(Reply::Array(items))
}
