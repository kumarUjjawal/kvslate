use std::collections::HashSet;

use bytes::Bytes;

use crate::command::sets::{Algebra, AlgebraOutput, Sample, Set};

use super::{Context, add_count};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit, wrong_type};
use crate::resp::Reply;
use crate::storage::{Root, StorageError, Value};

pub(super) async fn evaluate(
    context: Context<'_>,
    _scope: Scope,
    command: Set,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    if let Set::Algebra {
        operation,
        output,
        keys,
    } = command
    {
        return algebra(context, operation, output, &keys, work)
            .await
            .map(Effects::from);
    }
    let (generation, count) = match set_metadata(context.live()) {
        Ok(metadata) => metadata,
        Err(reply) => return Ok(reply.into()),
    };
    let key = context.key;
    let tx = context.txn;
    Ok(match command {
        Set::Add(members) => {
            let generation = context.generation(generation).await?;
            let mut added = 0;
            for member in members {
                if tx.get_field(key, generation, &member).await?.is_none() {
                    tx.put_field(key, generation, &member, Bytes::new())?;
                    added += 1;
                }
            }
            if added > 0 {
                context.replace(Some(Value::Set {
                    generation,
                    count: add_count(count, added)?,
                }))?;
            }
            Reply::Integer(added as i64)
        }
        Set::Remove(members) => {
            let Some(generation) = generation else {
                return Ok(Reply::Integer(0).into());
            };
            let mut removed = 0;
            for member in members {
                if tx.get_field(key, generation, &member).await?.is_some() {
                    tx.delete_field(key, generation, &member)?;
                    removed += 1;
                }
            }
            if removed > 0 {
                let count = count.checked_sub(removed).ok_or(StorageError::Format)?;
                context.replace((count > 0).then_some(Value::Set { generation, count }))?;
            }
            Reply::Integer(removed as i64)
        }
        Set::Contains(member) => {
            let present = match generation {
                Some(generation) => tx.get_field(key, generation, &member).await?.is_some(),
                None => false,
            };
            Reply::Integer(i64::from(present))
        }
        Set::ContainsMany(members) => {
            let mut replies = Vec::with_capacity(members.len());
            for member in members {
                let present = match generation {
                    Some(generation) => tx.get_field(key, generation, &member).await?.is_some(),
                    None => false,
                };
                replies.push(Reply::Integer(i64::from(present)));
            }
            Reply::Array(replies)
        }
        Set::Sample(mode, requested) => {
            sample(context, generation, count, mode, requested, work).await?
        }
        Set::Move {
            destination,
            member,
        } => {
            if let Some(generation) = generation {
                move_member(context, generation, count, &destination, &member).await?
            } else {
                Reply::Integer(0)
            }
        }
        Set::Algebra { .. } => unreachable!(),
        Set::Count => Reply::Integer(count as i64),
        Set::Members => {
            let Some(generation) = generation else {
                return Ok(Reply::Set(vec![]).into());
            };
            if count > work.rows as u64 {
                return Ok(reply_limit().into());
            }
            let mut scan = tx.scan_hash_components(key, generation, None).await?;
            let mut items = Vec::new();
            let mut size = 16;
            while let Some((member, _, value)) = scan.next().await? {
                if !value.is_empty() || items.len() == count as usize {
                    return Err(StorageError::Format);
                }
                size += 16 + member.len();
                if size > work.reply_bytes {
                    return Ok(reply_limit().into());
                }
                items.push(Reply::bulk(member));
            }
            if items.len() != count as usize {
                return Err(StorageError::Format);
            }
            Reply::Set(items)
        }
    }
    .into())
}

async fn sample(
    context: Context<'_>,
    generation: Option<u64>,
    count: u64,
    mode: Sample,
    requested: Option<i64>,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let with_replacement = requested.is_some_and(|n| n < 0);
    let requested_count = requested.unwrap_or(1).unsigned_abs();
    let take = if with_replacement && count != 0 {
        requested_count
    } else {
        count.min(requested_count)
    };

    let mut selected = Vec::new();
    if let (Some(generation), 1..) = (generation, take) {
        if count > work.rows as u64
            || take > work.rows as u64
            || mode == Sample::Pop && take > work.mutations as u64
        {
            return Ok(set_work_limit());
        }

        let mut scan = context.txn.scan_fields(context.key, generation).await?;
        let mut members = Vec::with_capacity(count as usize);
        let mut bytes = 0;
        while let Some((member, value)) = scan.next().await? {
            if !value.is_empty() || members.len() == count as usize {
                return Err(StorageError::Format);
            }
            bytes += 16 + member.len();
            if bytes > work.temporary_bytes {
                return Ok(set_work_limit());
            }
            members.push(member);
        }
        if members.len() != count as usize {
            return Err(StorageError::Format);
        }

        let mut reply_bytes = 16;
        for i in 0..take as usize {
            let member = if with_replacement {
                &members[random_index(members.len())]
            } else {
                // Partial Fisher-Yates shuffle. Previously selected members stay in the prefix.
                let index = i + random_index(members.len() - i);
                members.swap(i, index);
                &members[i]
            };
            reply_bytes += 16 + member.len();
            if reply_bytes > work.reply_bytes {
                return Ok(reply_limit());
            }
            selected.push(Reply::bulk(member.clone()));
        }

        if mode == Sample::Pop {
            let remaining = count - take;
            if remaining > 0 {
                let removed = &members[..take as usize];
                if member_write_bytes(context.key, removed.iter()) > work.temporary_bytes {
                    return Ok(set_work_limit());
                }
                for member in removed {
                    context.txn.delete_field(context.key, generation, member)?;
                }
            }
            context.replace((remaining > 0).then_some(Value::Set {
                generation,
                count: remaining,
            }))?;
        }
    }

    Ok(match (requested, mode) {
        (None, _) => selected.pop().unwrap_or(Reply::Bulk(None)),
        (Some(_), Sample::Pop) => Reply::Set(selected),
        (Some(_), Sample::Random) => Reply::Array(selected),
    })
}

fn random_index(len: usize) -> usize {
    let len = len as u32;
    let bound = u32::MAX - u32::MAX % len;
    loop {
        // The low 32 bits of a v4 UUID contain no version or variant bits.
        let random = uuid::Uuid::new_v4().as_u128() as u32;
        if random < bound {
            return (random % len) as usize;
        }
    }
}

fn set_work_limit() -> Reply {
    Reply::error("ERR Kvslate set operation exceeds its work limit")
}

fn set_metadata(root: Option<&Root>) -> Result<(Option<u64>, u64), Reply> {
    match root.map(|root| &root.value) {
        Some(Value::Set { generation, count }) => Ok((Some(*generation), *count)),
        Some(_) => Err(wrong_type()),
        None => Ok((None, 0)),
    }
}

async fn move_member(
    source: Context<'_>,
    generation: u64,
    count: u64,
    destination: &[u8],
    member: &[u8],
) -> Result<Reply, StorageError> {
    let tx = source.txn;
    if source.key == destination {
        return Ok(Reply::Integer(i64::from(
            tx.get_field(source.key, generation, member)
                .await?
                .is_some(),
        )));
    }

    let destination = Context::load(tx, destination, source.now).await?;
    let (dest_generation, dest_count) = match set_metadata(destination.live()) {
        Ok(metadata) => metadata,
        Err(reply) => return Ok(reply),
    };
    if tx
        .get_field(source.key, generation, member)
        .await?
        .is_none()
    {
        return Ok(Reply::Integer(0));
    }
    let add_to_destination = match dest_generation {
        Some(generation) => tx
            .get_field(destination.key, generation, member)
            .await?
            .is_none(),
        None => true,
    };

    let remaining = count.checked_sub(1).ok_or(StorageError::Format)?;
    if add_to_destination {
        let count = add_count(dest_count, 1)?;
        let generation = destination.generation(dest_generation).await?;
        tx.put_field(destination.key, generation, member, Bytes::new())?;
        destination.replace(Some(Value::Set { generation, count }))?;
    }
    if remaining > 0 {
        tx.delete_field(source.key, generation, member)?;
    }
    source.replace((remaining > 0).then_some(Value::Set {
        generation,
        count: remaining,
    }))?;
    Ok(Reply::Integer(1))
}

struct SetInput<'a> {
    key: &'a [u8],
    generation: u64,
    count: u64,
}

async fn algebra(
    context: Context<'_>,
    operation: Algebra,
    output: AlgebraOutput,
    keys: &[Bytes],
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let mut seen = HashSet::new();
    let mut inputs = Vec::new();
    let mut known_empty = false;
    for (position, key) in keys.iter().enumerate() {
        if !seen.insert(key) {
            if operation == Algebra::Difference && *key == keys[0] {
                known_empty = true;
            }
            continue;
        }
        let loaded;
        let root = if key == context.key {
            context.live()
        } else {
            loaded = context.txn.load_live(key, context.now).await?;
            loaded.as_ref()
        };
        match set_metadata(root) {
            Ok((Some(generation), count)) => inputs.push(SetInput {
                key,
                generation,
                count,
            }),
            Ok((None, _)) => {
                known_empty |= operation == Algebra::Intersection
                    || operation == Algebra::Difference && position == 0;
            }
            Err(reply) => return Ok(reply),
        }
    }

    if known_empty {
        inputs.clear();
    }
    if operation == Algebra::Intersection {
        inputs.sort_unstable_by_key(|input| input.count);
    }
    let candidate_count = if operation == Algebra::Union {
        inputs.len()
    } else {
        inputs.len().min(1)
    };
    let (candidates, probes) = inputs.split_at(candidate_count);
    let require_present = operation == Algebra::Intersection;
    let mut rows_left = work.rows;
    let mut bytes = 16;
    let mut cardinality = 0;
    let mut members = HashSet::new();
    for input in candidates {
        let mut scan = context.txn.scan_fields(input.key, input.generation).await?;
        'candidate: for _ in 0..input.count {
            if rows_left == 0 {
                return Ok(set_work_limit());
            }
            rows_left -= 1;
            let Some((member, value)) = scan.next().await? else {
                return Err(StorageError::Format);
            };
            if !value.is_empty() {
                return Err(StorageError::Format);
            }
            for probe in probes {
                if rows_left == 0 {
                    return Ok(set_work_limit());
                }
                rows_left -= 1;
                let present = context
                    .txn
                    .get_field(probe.key, probe.generation, &member)
                    .await?
                    .is_some();
                if present != require_present {
                    continue 'candidate;
                }
            }

            if let AlgebraOutput::Card(limit) = output {
                cardinality += 1;
                if limit != 0 && cardinality as u64 == limit {
                    return Ok(Reply::Integer(cardinality));
                }
            } else if !members.contains(&member) {
                bytes += 16 + member.len();
                if output == AlgebraOutput::Members && bytes > work.reply_bytes {
                    return Ok(reply_limit());
                }
                if bytes > work.temporary_bytes {
                    return Ok(set_work_limit());
                }
                members.insert(member);
            }
        }
        if scan.next().await?.is_some() {
            return Err(StorageError::Format);
        }
    }

    match output {
        AlgebraOutput::Card(_) => Ok(Reply::Integer(cardinality)),
        AlgebraOutput::Members => Ok(Reply::Set(members.into_iter().map(Reply::bulk).collect())),
        AlgebraOutput::Store => store_members(context, members, work).await,
    }
}

async fn store_members(
    context: Context<'_>,
    members: HashSet<Bytes>,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let count = members.len();
    if count > work.mutations as usize
        || member_write_bytes(context.key, members.iter()) > work.temporary_bytes
    {
        return Ok(set_work_limit());
    }
    let tx = context.txn;
    let next = if members.is_empty() {
        if context.live().is_none() {
            return Ok(Reply::Integer(0));
        }
        None
    } else {
        let generation = tx.allocate_generation().await?;
        for member in members {
            tx.put_field(context.key, generation, &member, Bytes::new())?;
        }
        Some(Root {
            deadline: None,
            value: Value::Set {
                generation,
                count: count as u64,
            },
        })
    };
    tx.replace_root(context.key, context.previous.as_ref(), next.as_ref())?;
    Ok(Reply::Integer(count as i64))
}

// Staged member keys repeat the collection key and escape both binary components.
fn member_write_bytes<'a>(key: &[u8], members: impl Iterator<Item = &'a Bytes>) -> usize {
    let encoded_len = |bytes: &[u8]| bytes.len() + bytes.iter().filter(|&&byte| byte == 0).count();
    let prefix = 16 + encoded_len(key);
    members
        .map(|member| prefix + encoded_len(member))
        .fold(0, usize::saturating_add)
}
