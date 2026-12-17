use bytes::Bytes;
use std::ops::Range;

use crate::command::strings::StringCondition;

use crate::command::{
    integer, invalid_int,
    keys::Expiration,
    strings::{
        BitOperation, BitRange, CompareAction, Existence, FieldAction, FieldOperation,
        FieldOverflow, GetAction, LcsReply, SetOptions, StringCommand, float,
    },
};
use crate::keyspace::{Effects, Scope, WorkBudget, invalid_expiry, reply_limit, wrong_type};
use crate::resp::{MAX_FRAME, Reply};
use crate::storage::{Root, StorageError, Txn, Value};

pub(crate) fn string_reply(root: Option<Root>, strict_type: bool) -> Reply {
    match root.map(|root| root.value) {
        Some(Value::String(value)) => Reply::bulk(value),
        Some(_) if strict_type => wrong_type(),
        _ => Reply::Bulk(None),
    }
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    command: StringCommand,
    now: i64,
    work: &mut WorkBudget,
) -> Result<Effects, StorageError> {
    use StringCommand::*;
    Ok(match command {
        Get(key) => string_reply(txn.load_live(&key, now).await?, true),
        Strlen(key) => match txn.load_live(&key, now).await?.map(|root| root.value) {
            Some(Value::String(value)) => Reply::Integer(value.len() as i64),
            Some(_) => wrong_type(),
            None => Reply::Integer(0),
        },
        Set(key, value, options) => set(txn, key, value, options, now, "set").await?,
        SetNx(key, value) => {
            let options = SetOptions {
                existence: Existence::Missing,
                ..SetOptions::default()
            };
            let reply = set(txn, key, value, options, now, "setnx").await?;
            Reply::Integer(i64::from(matches!(reply, Reply::Simple("OK"))))
        }
        SetEx(key, value, expiry, name) => {
            let options = SetOptions {
                expiry: Some(expiry),
                ..SetOptions::default()
            };
            set(txn, key, value, options, now, name).await?
        }
        GetSet(key, value) => {
            let options = SetOptions {
                get: true,
                ..SetOptions::default()
            };
            set(txn, key, value, options, now, "getset").await?
        }
        GetEx(key, action) => get_ex(txn, key, action, now).await?,
        Mget(keys) => {
            let mut replies = Vec::with_capacity(keys.len());
            let mut size = 16;
            for key in keys {
                let reply = string_reply(txn.load_live(&key, now).await?, false);
                size += 16
                    + match &reply {
                        Reply::Bulk(Some(bytes)) => bytes.len(),
                        _ => 0,
                    };
                if size > work.reply_bytes {
                    return Ok(reply_limit().into());
                }
                replies.push(reply);
            }
            Reply::Array(replies)
        }
        Mset(pairs) => {
            for (key, value) in pairs {
                let previous = txn.get_root(&key).await?;
                txn.replace_root(&key, previous.as_ref(), Some(&Root::string(value)))?;
            }
            Reply::Simple("OK")
        }
        Add(key, delta) => add(txn, key, delta, now).await?,
        Append(key, suffix) => edit_string(txn, &key, None, &suffix, now, work).await?,
        GetRange(key, start, end) => {
            let root = txn.load_live(&key, now).await?;
            match string_value(root.as_ref()) {
                Ok(Some(value)) => Reply::bulk(value.slice(string_range(value.len(), start, end))),
                Ok(None) => Reply::bulk(Bytes::new()),
                Err(reply) => reply,
            }
        }
        SetRange(key, offset, value) => {
            let Ok(offset) = usize::try_from(offset) else {
                return Ok(Reply::error("ERR offset is out of range").into());
            };
            edit_string(txn, &key, Some(offset), &value, now, work).await?
        }
        Lcs(left, right, mode) => {
            let left = txn.load_live(&left, now).await?;
            let right = txn.load_live(&right, now).await?;
            match (string_value(left.as_ref()), string_value(right.as_ref())) {
                (Ok(left), Ok(right)) => lcs(
                    left.map_or(&[], Bytes::as_ref),
                    right.map_or(&[], Bytes::as_ref),
                    mode,
                    work,
                ),
                _ => Reply::error("ERR The specified keys must contain string values"),
            }
        }
        MsetConditional(pairs, options) => mset_conditional(txn, pairs, options, now).await?,
        Compare(key, expected, action) => compare_string(txn, &key, &expected, action, now).await?,
        Delex(key, condition) => delex(txn, &key, condition, now).await?,
        AddFloat(key, delta) => add_float(txn, &key, delta, now).await?,
        GetBit(key, offset) => {
            let root = txn.load_live(&key, now).await?;
            match string_value(root.as_ref()) {
                Ok(value) => {
                    Reply::Integer(i64::from(value.is_some_and(|v| get_bit(v, offset as u64))))
                }
                Err(reply) => reply,
            }
        }
        SetBit(key, offset, bit) => set_bit(txn, &key, offset as u64, bit, now, work).await?,
        BitCount(key, range) => {
            let root = txn.load_live(&key, now).await?;
            match string_value(root.as_ref()) {
                Ok(Some(value)) => Reply::Integer(
                    bit_bytes(value, &range)
                        .map(|(_, byte, mask)| i64::from((byte & mask).count_ones()))
                        .sum(),
                ),
                Ok(None) => Reply::Integer(0),
                Err(reply) => reply,
            }
        }
        BitPos(key, bit, range) => {
            let root = txn.load_live(&key, now).await?;
            match string_value(root.as_ref()) {
                Ok(Some(value)) => Reply::Integer(bit_position(value, bit, &range)),
                Ok(None) => Reply::Integer(if bit { -1 } else { 0 }),
                Err(reply) => reply,
            }
        }
        BitOp(operation, destination, sources) => {
            bitop(txn, operation, &destination, &sources, now, work).await?
        }
        BitField(key, fields) => bitfield(txn, &key, fields, now, work).await?,
        PfAdd(key, elements) => pfadd(txn, &key, &elements, now).await?,
        PfCount(keys) => hll_union(txn, None, &keys, now, work).await?,
        PfMerge(destination, keys) => hll_union(txn, Some(destination), &keys, now, work).await?,
    }
    .into())
}

const HLL_INDEX_BITS: u32 = 14;
const HLL_REGISTERS: usize = 1 << HLL_INDEX_BITS;
const HLL_HASH_BITS: u32 = 64 - HLL_INDEX_BITS;
const HLL_MAX_RANK: u8 = (HLL_HASH_BITS + 1) as u8;
const HLL_HEADER: usize = 16;
const HLL_DENSE_BYTES: usize = HLL_REGISTERS * 6 / 8;

async fn pfadd(txn: &Txn, key: &[u8], elements: &[Bytes], now: i64) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let mut registers = vec![0; HLL_REGISTERS];
    if let Err(reply) = merge_hll_root(&mut registers, live) {
        return Ok(reply);
    }
    let mut changed = live.is_none();
    for element in elements {
        let hash = hll_hash(element);
        let index = hash as usize & (HLL_REGISTERS - 1);
        let suffix = (hash >> HLL_INDEX_BITS) | (1 << HLL_HASH_BITS);
        let rank = (suffix.trailing_zeros() + 1) as u8;
        if rank > registers[index] {
            registers[index] = rank;
            changed = true;
        }
    }
    if changed {
        replace_string(
            txn,
            key,
            previous.as_ref(),
            encode_hll(&registers),
            live.and_then(|root| root.deadline),
        )?;
    }
    Ok(Reply::Integer(i64::from(changed)))
}

async fn hll_union(
    txn: &Txn,
    destination: Option<Bytes>,
    sources: &[Bytes],
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    if sources.len() + usize::from(destination.is_some()) > work.temporary_bytes / HLL_REGISTERS {
        return Ok(Reply::error(
            "ERR Kvslate HyperLogLog exceeds its work limit",
        ));
    }
    let previous = match &destination {
        Some(key) => txn.get_root(key).await?,
        None => None,
    };
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let mut registers = vec![0; HLL_REGISTERS];
    if let Err(reply) = merge_hll_root(&mut registers, live) {
        return Ok(reply);
    }
    for key in sources {
        let source = txn.load_live(key, now).await?;
        if let Err(reply) = merge_hll_root(&mut registers, source.as_ref()) {
            return Ok(reply);
        }
    }
    if let Some(key) = destination {
        replace_string(
            txn,
            &key,
            previous.as_ref(),
            encode_hll(&registers),
            live.and_then(|root| root.deadline),
        )?;
        return Ok(Reply::Simple("OK"));
    }
    Ok(hll_estimate(&registers))
}

fn merge_hll_root(registers: &mut [u8], root: Option<&Root>) -> Result<(), Reply> {
    if let Some(value) = string_value(root)? {
        merge_hll_bytes(registers, value)?;
    }
    Ok(())
}

fn merge_hll_bytes(registers: &mut [u8], value: &[u8]) -> Result<(), Reply> {
    if value.len() >= HLL_HEADER && value.starts_with(b"HYLL") {
        let payload = &value[HLL_HEADER..];
        match value[4] {
            0 if payload.len() == HLL_DENSE_BYTES => {
                for (values, output) in payload.chunks_exact(3).zip(registers.chunks_exact_mut(4)) {
                    let packed = u32::from_le_bytes([values[0], values[1], values[2], 0]);
                    for (index, slot) in output.iter_mut().enumerate() {
                        let rank = ((packed >> (6 * index)) & 63) as u8;
                        if rank > HLL_MAX_RANK {
                            return Err(invalid_hll());
                        }
                        *slot = (*slot).max(rank);
                    }
                }
                return Ok(());
            }
            1 => return merge_sparse_hll(registers, payload),
            _ => {}
        }
    }
    Err(Reply::error(
        "WRONGTYPE Key is not a valid HyperLogLog string value.",
    ))
}

fn merge_sparse_hll(registers: &mut [u8], mut payload: &[u8]) -> Result<(), Reply> {
    let mut offset = 0;
    while let Some((&opcode, tail)) = payload.split_first() {
        payload = tail;
        let (repeat, rank) = match opcode {
            0x00..=0x3f => (usize::from(opcode) + 1, 0),
            0x40..=0x7f => {
                let (&second, tail) = payload.split_first().ok_or_else(invalid_hll)?;
                payload = tail;
                (
                    usize::from(u16::from_be_bytes([opcode & 63, second])) + 1,
                    0,
                )
            }
            _ => (usize::from(opcode & 3) + 1, ((opcode >> 2) & 31) + 1),
        };
        let end = offset + repeat;
        let range = registers.get_mut(offset..end).ok_or_else(invalid_hll)?;
        if rank != 0 {
            for slot in range {
                *slot = (*slot).max(rank);
            }
        }
        offset = end;
    }
    if offset != registers.len() {
        return Err(invalid_hll());
    }
    Ok(())
}

fn invalid_hll() -> Reply {
    Reply::error("INVALIDOBJ Corrupted HLL object detected")
}

fn encode_hll(registers: &[u8]) -> Bytes {
    // HYLL encoding 0 is dense. Mark the optional cardinality cache invalid.
    let mut value = Vec::with_capacity(HLL_HEADER + HLL_DENSE_BYTES);
    value.extend_from_slice(b"HYLL");
    value.resize(HLL_HEADER, 0);
    value[HLL_HEADER - 1] = 0x80;
    for ranks in registers.chunks_exact(4) {
        let packed = ranks
            .iter()
            .enumerate()
            .fold(0u32, |packed, (index, &rank)| {
                packed | (u32::from(rank) << (6 * index))
            });
        value.extend_from_slice(&packed.to_le_bytes()[..3]);
    }
    value.into()
}

// MurmurHash64A with the seed used by Redis's HYLL encoding.
fn hll_hash(element: &[u8]) -> u64 {
    const M: u64 = 0xc6a4_a793_5bd1_e995;
    const SHIFT: u32 = 47;
    let mut hash = 0xadc8_3b19 ^ (element.len() as u64).wrapping_mul(M);
    let mut blocks = element.chunks_exact(8);
    for block in &mut blocks {
        let mixed = u64::from_le_bytes(block.try_into().expect("eight-byte block")).wrapping_mul(M);
        hash = (hash ^ ((mixed ^ (mixed >> SHIFT)).wrapping_mul(M))).wrapping_mul(M);
    }
    let tail = blocks.remainder();
    if !tail.is_empty() {
        let mut bytes = [0; 8];
        bytes[..tail.len()].copy_from_slice(tail);
        hash = (hash ^ u64::from_le_bytes(bytes)).wrapping_mul(M);
    }
    hash = (hash ^ (hash >> SHIFT)).wrapping_mul(M);
    hash ^ (hash >> SHIFT)
}

fn hll_estimate(registers: &[u8]) -> Reply {
    // Ertl's histogram estimator, with endpoint corrections for empty and saturated registers.
    let mut histogram = [0u32; HLL_MAX_RANK as usize + 1];
    for &rank in registers {
        histogram[usize::from(rank)] += 1;
    }
    let count = HLL_REGISTERS as f64;
    let mut sum = count * hll_tau(1.0 - f64::from(histogram[HLL_MAX_RANK as usize]) / count);
    for &bucket in histogram[1..HLL_MAX_RANK as usize].iter().rev() {
        sum = 0.5 * (sum + f64::from(bucket));
    }
    sum += count * hll_sigma(f64::from(histogram[0]) / count);
    let estimate = (0.5 / std::f64::consts::LN_2 * count * count / sum).round();
    if estimate >= i64::MAX as f64 {
        return Reply::error("ERR HyperLogLog estimate is out of range");
    }
    Reply::Integer(estimate as i64)
}

fn hll_sigma(mut x: f64) -> f64 {
    if x == 1.0 {
        return f64::INFINITY;
    }
    let mut sum = x;
    let mut weight = 1.0;
    loop {
        x *= x;
        let next = sum + x * weight;
        if next == sum {
            return sum;
        }
        sum = next;
        weight *= 2.0;
    }
}

fn hll_tau(mut x: f64) -> f64 {
    if x == 0.0 || x == 1.0 {
        return 0.0;
    }
    let mut sum = 1.0 - x;
    let mut weight = 1.0;
    loop {
        x = x.sqrt();
        weight *= 0.5;
        let next = sum - (1.0 - x).powi(2) * weight;
        if next == sum {
            return sum / 3.0;
        }
        sum = next;
    }
}

fn get_bit(value: &[u8], offset: u64) -> bool {
    value
        .get((offset / 8) as usize)
        .is_some_and(|byte| *byte & bit_mask(offset) != 0)
}

fn bit_mask(offset: u64) -> u8 {
    0x80 >> (offset % 8)
}

fn write_bit(value: &mut [u8], offset: u64, bit: bool) {
    let byte = &mut value[(offset / 8) as usize];
    let mask = bit_mask(offset);
    *byte = (*byte & !mask) | if bit { mask } else { 0 };
}

async fn set_bit(
    txn: &Txn,
    key: &[u8],
    offset: u64,
    bit: bool,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let value = match string_value(live) {
        Ok(value) => value.map_or(&[][..], Bytes::as_ref),
        Err(reply) => return Ok(reply),
    };
    let len = value.len().max((offset / 8) as usize + 1);
    if len > MAX_FRAME.min(work.temporary_bytes) {
        return Ok(string_limit());
    }
    let old = get_bit(value, offset);
    if old == bit && len == value.len() {
        return Ok(Reply::Integer(i64::from(old)));
    }
    let mut value = padded_bitmap(value, len);
    write_bit(&mut value, offset, bit);
    replace_string(
        txn,
        key,
        previous.as_ref(),
        value.into(),
        live.and_then(|root| root.deadline),
    )?;
    Ok(Reply::Integer(i64::from(old)))
}

fn padded_bitmap(value: &[u8], len: usize) -> Vec<u8> {
    let mut result = vec![0; len];
    result[..value.len()].copy_from_slice(value);
    result
}

fn bit_indices(len: usize, range: &BitRange) -> Range<usize> {
    let bits_per_unit = if range.bits { 1 } else { 8 };
    let units = len * 8 / bits_per_unit;
    let start = relative_index(range.start, units).max(0) as usize;
    let end = range.end.map_or(units, |value| {
        (relative_index(value, units).max(0) as usize)
            .saturating_add(1)
            .min(units)
    });
    if start >= end {
        return 0..0;
    }
    start * bits_per_unit..end * bits_per_unit
}

fn bit_bytes(value: &[u8], range: &BitRange) -> impl Iterator<Item = (usize, u8, u8)> {
    let bits = bit_indices(value.len(), range);
    let start = bits.start / 8;
    let stop = bits.end.div_ceil(8);
    (start..stop).map(move |index| {
        let mut mask = u8::MAX;
        if index == start {
            mask >>= bits.start % 8;
        }
        if index + 1 == stop {
            mask &= u8::MAX << ((8 - bits.end % 8) % 8);
        }
        (index, value[index], mask)
    })
}

fn bit_position(value: &[u8], bit: bool, range: &BitRange) -> i64 {
    let mut bytes = bit_bytes(value, range).peekable();
    if bytes.peek().is_none() {
        return -1;
    }
    bytes
        .find_map(|(index, byte, mask)| {
            let candidates = (if bit { byte } else { !byte }) & mask;
            (candidates != 0).then(|| (index * 8 + candidates.leading_zeros() as usize) as i64)
        })
        .unwrap_or_else(|| {
            if !bit && range.end.is_none() {
                (value.len() * 8) as i64
            } else {
                -1
            }
        })
}

async fn bitop(
    txn: &Txn,
    operation: BitOperation,
    destination: &[u8],
    sources: &[Bytes],
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let mut result = Vec::new();
    let mut longest = 0;
    let mut remaining = work.temporary_bytes;
    for (index, key) in sources.iter().enumerate() {
        let root = txn.load_live(key, now).await?;
        let value = match string_value(root.as_ref()) {
            Ok(value) => value.map_or(&[][..], Bytes::as_ref),
            Err(reply) => return Ok(reply),
        };
        let Some(budget) = remaining.checked_sub(value.len()) else {
            return Ok(Reply::error("ERR Kvslate BITOP exceeds its work limit"));
        };
        remaining = budget;
        longest = longest.max(value.len());
        match operation {
            BitOperation::Not => result.extend(value.iter().map(|byte| !byte)),
            BitOperation::And if index == 0 => result.extend_from_slice(value),
            BitOperation::And => {
                result.truncate(value.len());
                for (dst, src) in result.iter_mut().zip(value) {
                    *dst &= src;
                }
            }
            BitOperation::Or | BitOperation::Xor => {
                result.reserve_exact(value.len().saturating_sub(result.len()));
                result.resize(result.len().max(value.len()), 0);
                for (dst, src) in result.iter_mut().zip(value) {
                    if matches!(operation, BitOperation::Or) {
                        *dst |= src;
                    } else {
                        *dst ^= src;
                    }
                }
            }
        }
    }
    let previous = txn.get_root(destination).await?;
    if longest != 0 {
        result.resize(longest, 0);
        replace_string(txn, destination, previous.as_ref(), result.into(), None)?;
    } else if let Some(root) = previous.as_ref().filter(|root| root.is_live(now)) {
        txn.replace_root(destination, Some(root), None)?;
    }
    Ok(Reply::Integer(longest as i64))
}

async fn bitfield(
    txn: &Txn,
    key: &[u8],
    fields: Vec<FieldOperation>,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let value = match string_value(live) {
        Ok(value) => value.map_or(&[][..], Bytes::as_ref),
        Err(reply) => return Ok(reply),
    };
    let required = fields
        .iter()
        .filter(|field| !matches!(field.action, FieldAction::Get))
        .map(|field| (u64::from(field.offset) + u64::from(field.width)).div_ceil(8) as usize)
        .max();
    if required.is_some_and(|bytes| bytes > MAX_FRAME.min(work.temporary_bytes)) {
        return Ok(string_limit());
    }
    let mut output = required.map(|len| padded_bitmap(value, len.max(value.len())));
    let mut changed = output
        .as_ref()
        .is_some_and(|output| output.len() > value.len());
    let mut replies = Vec::with_capacity(fields.len());
    for field in fields {
        let current = output.as_deref().unwrap_or(value);
        let start = u64::from(field.offset);
        let end = start + u64::from(field.width);
        let raw = (start..end).fold(0u64, |n, offset| {
            (n << 1) | u64::from(get_bit(current, offset))
        });
        let old = field_integer(raw, &field);
        let (candidate, returns_old) = match field.action {
            FieldAction::Get => {
                replies.push(Reply::Integer(old));
                continue;
            }
            FieldAction::Set(value) if field.signed => (i128::from(value), true),
            FieldAction::Set(value) => (i128::from(value as u64), true),
            FieldAction::Increment(delta) => (i128::from(old) + i128::from(delta), false),
        };
        let Some(next) = field_value(candidate, &field) else {
            replies.push(Reply::Bulk(None));
            continue;
        };
        let value = output.as_mut().expect("write fields reserve a bitmap");
        for offset in start..end {
            write_bit(value, offset, next & (1 << (end - offset - 1)) != 0);
        }
        changed |= raw != next;
        replies.push(Reply::Integer(if returns_old {
            old
        } else {
            field_integer(next, &field)
        }));
    }
    if changed {
        replace_string(
            txn,
            key,
            previous.as_ref(),
            output.expect("changed bitmap").into(),
            live.and_then(|root| root.deadline),
        )?;
    }
    Ok(Reply::Array(replies))
}

fn field_integer(raw: u64, field: &FieldOperation) -> i64 {
    if field.signed {
        let shift = 64 - field.width;
        ((raw << shift) as i64) >> shift
    } else {
        raw as i64
    }
}

fn field_value(value: i128, field: &FieldOperation) -> Option<u64> {
    let mask = (1i128 << field.width) - 1;
    let (min, max) = if field.signed {
        (!(mask >> 1), mask >> 1)
    } else {
        (0, mask)
    };
    let result = match field.overflow {
        FieldOverflow::Wrap => value,
        FieldOverflow::Saturate => value.clamp(min, max),
        FieldOverflow::Fail if !(min..=max).contains(&value) => return None,
        FieldOverflow::Fail => value,
    };
    Some((result & mask) as u64)
}

fn conditional_deadline(expiry: Option<Expiration>, now: i64) -> Result<Option<i64>, Reply> {
    expiry
        .map(|expiration| {
            expiration
                .deadline(now)
                .filter(|_| expiration.value > 0)
                .ok_or_else(|| Reply::error("ERR out of numeric range"))
        })
        .transpose()
}

async fn mset_conditional(
    txn: &Txn,
    pairs: Vec<(Bytes, Bytes)>,
    options: SetOptions,
    now: i64,
) -> Result<Reply, StorageError> {
    let deadline = match conditional_deadline(options.expiry, now) {
        Ok(deadline) => deadline,
        Err(reply) => return Ok(reply),
    };
    if options.existence != Existence::Any {
        for (key, _) in &pairs {
            let exists = txn.load_live(key, now).await?.is_some();
            if exists != (options.existence == Existence::Present) {
                return Ok(Reply::Integer(0));
            }
        }
    }
    for (key, value) in pairs {
        let previous = txn.get_root(&key).await?;
        let deadline = if options.keep_ttl {
            previous
                .as_ref()
                .filter(|root| root.is_live(now))
                .and_then(|root| root.deadline)
        } else {
            deadline
        };
        replace_string(txn, &key, previous.as_ref(), value, deadline)?;
    }
    Ok(Reply::Integer(1))
}

async fn compare_string(
    txn: &Txn,
    key: &[u8],
    expected: &[u8],
    action: CompareAction,
    now: i64,
) -> Result<Reply, StorageError> {
    let (replacement, deadline) = match action {
        CompareAction::Delete => (None, None),
        CompareAction::Set(value, expiry) => match conditional_deadline(expiry, now) {
            Ok(deadline) => (Some(value), deadline),
            Err(reply) => return Ok(reply),
        },
    };
    let live = txn.load_live(key, now).await?;
    match string_value(live.as_ref()) {
        Ok(Some(value)) if value.as_ref() == expected => {
            if let Some(value) = replacement {
                replace_string(txn, key, live.as_ref(), value, deadline)?;
            } else {
                txn.replace_root(key, live.as_ref(), None)?;
            }
            Ok(Reply::Integer(1))
        }
        Ok(Some(_)) => Ok(Reply::Integer(0)),
        Ok(None) => Ok(Reply::Integer(-1)),
        Err(reply) => Ok(reply),
    }
}

async fn delex(
    txn: &Txn,
    key: &[u8],
    condition: Option<StringCondition>,
    now: i64,
) -> Result<Reply, StorageError> {
    let live = txn.load_live(key, now).await?;
    match string_value(live.as_ref()) {
        Ok(Some(value)) if condition.as_ref().is_none_or(|c| c.matches(Some(value))) => {
            txn.replace_root(key, live.as_ref(), None)?;
            Ok(Reply::Integer(1))
        }
        Ok(_) => Ok(Reply::Integer(0)),
        Err(reply) => Ok(reply),
    }
}

impl StringCondition {
    fn matches(&self, value: Option<&Bytes>) -> bool {
        match self {
            Self::Value { expected, equal } => (value == Some(expected)) == *equal,
            Self::Digest { expected, equal } => {
                value.is_some_and(|value| {
                    let actual = format!("{:016x}", digest::xxh3(value));
                    actual.as_bytes().eq_ignore_ascii_case(expected)
                }) == *equal
            }
        }
    }
}

async fn add_float(txn: &Txn, key: &[u8], delta: f64, now: i64) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let current = match string_value(live) {
        Ok(Some(value)) if !value.is_empty() => match float(value) {
            Ok(number) => number,
            Err(reply) => return Ok(reply),
        },
        Ok(_) => 0.0,
        Err(reply) => return Ok(reply),
    };
    let next = current + delta;
    if !next.is_finite() {
        return Ok(Reply::error(
            "ERR Invalid argument: increment would produce NaN or Infinity",
        ));
    }
    let value = Bytes::from(format_float(next));
    replace_string(
        txn,
        key,
        previous.as_ref(),
        value.clone(),
        live.and_then(|root| root.deadline),
    )?;
    Ok(Reply::bulk(value))
}

fn format_float(value: f64) -> String {
    // Kvrocks writes binary64 values with 17 significant digits, using general format.
    let scientific = format!("{value:.16e}");
    let (mantissa, exponent) = scientific.split_once('e').expect("scientific format");
    let exponent: i32 = exponent.parse().expect("scientific exponent");
    if (-4..17).contains(&exponent) {
        let places = (16 - exponent) as usize;
        let fixed = format!("{value:.places$}");
        return if places == 0 {
            fixed
        } else {
            fixed.trim_end_matches('0').trim_end_matches('.').to_owned()
        };
    }
    let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
    format!("{mantissa}e{exponent:+03}")
}

fn string_value(root: Option<&Root>) -> Result<Option<&Bytes>, Reply> {
    match root.map(|root| &root.value) {
        None => Ok(None),
        Some(Value::String(value)) => Ok(Some(value)),
        Some(_) => Err(wrong_type()),
    }
}

fn string_range(len: usize, start: i64, end: i64) -> Range<usize> {
    if start < 0 && end < 0 && start > end {
        return 0..0;
    }
    let start = relative_index(start, len).max(0) as usize;
    let end = (relative_index(end, len).max(0) as usize)
        .saturating_add(1)
        .min(len);
    start.min(end)..end
}

fn relative_index(index: i64, len: usize) -> i64 {
    if index < 0 { len as i64 + index } else { index }
}

fn string_limit() -> Reply {
    Reply::error("ERR Kvslate string exceeds its size limit")
}

fn replace_string(
    txn: &Txn,
    key: &[u8],
    previous: Option<&Root>,
    value: Bytes,
    deadline: Option<i64>,
) -> Result<(), StorageError> {
    let mut root = Root::string(value);
    root.deadline = deadline;
    txn.replace_root(key, previous, Some(&root))
}

async fn edit_string(
    txn: &Txn,
    key: &[u8],
    offset: Option<usize>,
    replacement: &[u8],
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let existing = match string_value(live) {
        Ok(value) => value.map_or(&[][..], Bytes::as_ref),
        Err(reply) => return Ok(reply),
    };
    if offset.is_some() && replacement.is_empty() {
        return Ok(Reply::Integer(existing.len() as i64));
    }
    let start = offset.unwrap_or(existing.len());
    let Some(end) = start.checked_add(replacement.len()) else {
        return Ok(string_limit());
    };
    let len = end.max(existing.len());
    if len > MAX_FRAME.min(work.temporary_bytes) {
        return Ok(string_limit());
    }
    let mut value = Vec::with_capacity(len);
    value.extend_from_slice(existing);
    value.resize(len, 0);
    value[start..end].copy_from_slice(replacement);
    replace_string(
        txn,
        key,
        previous.as_ref(),
        value.into(),
        live.and_then(|root| root.deadline),
    )?;
    Ok(Reply::Integer(len as i64))
}

fn lcs(left: &[u8], right: &[u8], mode: LcsReply, work: &WorkBudget) -> Reply {
    if left.is_empty() || right.is_empty() {
        return match mode {
            LcsReply::Sequence => Reply::bulk(Bytes::new()),
            LcsReply::Length => Reply::Integer(0),
            LcsReply::Indices { .. } => lcs_indices(Vec::new(), 0),
        };
    }
    let columns = right.len() + 1;
    // Leave half the temporary budget for backtracking and constructing the reply.
    let max_cells = work.temporary_bytes / (2 * size_of::<u32>());
    let Some(cells) = (left.len() + 1)
        .checked_mul(columns)
        .filter(|&size| size <= max_cells)
    else {
        return Reply::error("ERR Kvslate LCS exceeds its work limit");
    };
    let mut lengths = vec![0u32; cells];
    for (i, &a) in left.iter().enumerate() {
        let row = (i + 1) * columns;
        for (j, &b) in right.iter().enumerate() {
            let index = row + j + 1;
            lengths[index] = if a == b {
                lengths[index - columns - 1] + 1
            } else {
                lengths[index - columns].max(lengths[index - 1])
            };
        }
    }
    let length = lengths[cells - 1] as usize;
    if matches!(mode, LcsReply::Length) {
        return Reply::Integer(length as i64);
    }

    let mut sequence = Vec::new();
    let mut matches = Vec::new();
    let (mut i, mut j) = (left.len(), right.len());
    while i != 0 && j != 0 {
        if left[i - 1] == right[j - 1] {
            let (end_i, end_j) = (i - 1, j - 1);
            while i != 0 && j != 0 && left[i - 1] == right[j - 1] {
                i -= 1;
                j -= 1;
            }
            match mode {
                LcsReply::Sequence => sequence.extend(left[i..=end_i].iter().rev().copied()),
                LcsReply::Indices {
                    with_length,
                    minimum,
                } => {
                    let len = (end_i - i + 1) as i64;
                    if len >= minimum {
                        let mut pair = vec![lcs_range(i, end_i), lcs_range(j, end_j)];
                        if with_length {
                            pair.push(Reply::Integer(len));
                        }
                        matches.push(Reply::Array(pair));
                    }
                }
                LcsReply::Length => unreachable!(),
            }
        } else if lengths[(i - 1) * columns + j] > lengths[i * columns + j - 1] {
            i -= 1;
        } else {
            j -= 1;
        }
    }
    match mode {
        LcsReply::Indices { .. } => lcs_indices(matches, length),
        _ => {
            sequence.reverse();
            Reply::bulk(sequence)
        }
    }
}

fn lcs_range(start: usize, end: usize) -> Reply {
    Reply::Array(vec![
        Reply::Integer(start as i64),
        Reply::Integer(end as i64),
    ])
}

fn lcs_indices(matches: Vec<Reply>, length: usize) -> Reply {
    Reply::Map(vec![
        (Reply::bulk("matches"), Reply::Array(matches)),
        (Reply::bulk("len"), Reply::Integer(length as i64)),
    ])
}

async fn set(
    txn: &Txn,
    key: Bytes,
    value: Bytes,
    options: SetOptions,
    now: i64,
    name: &'static str,
) -> Result<Reply, StorageError> {
    let mut root = Root::string(value);
    if let Some(expiration) = options.expiry {
        let Some(deadline) = expiration.deadline(now).filter(|_| expiration.value > 0) else {
            return Ok(invalid_expiry(name));
        };
        root.deadline = Some(deadline);
    }
    let previous = txn.get_root(&key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let comparison_failed = if let Some(comparison) = options.comparison {
        match string_value(live) {
            Ok(value) => !comparison.matches(value),
            Err(reply) => return Ok(reply),
        }
    } else {
        false
    };
    let mut reply = Reply::Simple("OK");
    if options.get {
        reply = string_reply(live.cloned(), true);
        if matches!(reply, Reply::Error(_)) {
            return Ok(reply);
        }
    }
    if comparison_failed
        || (options.existence == Existence::Missing && live.is_some())
        || (options.existence == Existence::Present && live.is_none())
    {
        return Ok(if options.get {
            reply
        } else {
            Reply::Bulk(None)
        });
    }
    if options.keep_ttl {
        root.deadline = live.and_then(|root| root.deadline);
    }
    txn.replace_root(&key, previous.as_ref(), Some(&root))?;
    Ok(reply)
}

async fn get_ex(txn: &Txn, key: Bytes, action: GetAction, now: i64) -> Result<Reply, StorageError> {
    let Some(root) = txn.load_live(&key, now).await? else {
        return Ok(Reply::Bulk(None));
    };
    let Value::String(value) = &root.value else {
        return Ok(wrong_type());
    };
    let reply = Reply::bulk(value.clone());
    let deadline = match action {
        GetAction::Keep => return Ok(reply),
        GetAction::Delete => {
            txn.replace_root(&key, Some(&root), None)?;
            return Ok(reply);
        }
        GetAction::Persist => None,
        GetAction::Expire(unit, bytes) => {
            let value = match integer(&bytes) {
                Ok(value) => value,
                Err(reply) => return Ok(reply),
            };
            let expiration = Expiration { unit, value };
            let Some(deadline) = expiration.deadline(now).filter(|_| value > 0) else {
                return Ok(invalid_expiry("getex"));
            };
            if deadline <= now {
                txn.replace_root(&key, Some(&root), None)?;
                return Ok(reply);
            }
            Some(deadline)
        }
    };
    if root.deadline != deadline {
        txn.change_deadline(&key, root, deadline)?;
    }
    Ok(reply)
}

async fn add(txn: &Txn, key: Bytes, delta: i64, now: i64) -> Result<Reply, StorageError> {
    let previous = txn.get_root(&key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let (value, deadline) = match live {
        None => (0, None),
        Some(Root {
            value: Value::String(value),
            deadline,
        }) => {
            let Ok(value) = integer(value) else {
                return Ok(invalid_int());
            };
            (value, *deadline)
        }
        _ => return Ok(wrong_type()),
    };
    let Some(next) = value.checked_add(delta) else {
        return Ok(Reply::error("ERR increment or decrement would overflow"));
    };
    let mut root = Root::string(next.to_string().into());
    root.deadline = deadline;
    txn.replace_root(&key, previous.as_ref(), Some(&root))?;
    Ok(Reply::Integer(next))
}

// Scalar seed-zero XXH3-64 used by Kvrocks's digest conditions.
// Adapted from the xxHash reference implementation, https://github.com/Cyan4973/xxHash.
/*
 * Copyright (C) 2012-2023 Yann Collet
 *
 * BSD 2-Clause License (https://www.opensource.org/licenses/bsd-license.php)
 *
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are
 * met:
 *
 *    * Redistributions of source code must retain the above copyright
 *      notice, this list of conditions and the following disclaimer.
 *    * Redistributions in binary form must reproduce the above
 *      copyright notice, this list of conditions and the following disclaimer
 *      in the documentation and/or other materials provided with the
 *      distribution.
 *
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
 * "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
 * LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
 * A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
 * OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
 * SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
 * LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
 * DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
 * THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
 * (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */
mod digest {
    const PRIME32_1: u64 = 0x9e37_79b1;
    const PRIME32_2: u64 = 0x85eb_ca77;
    const PRIME32_3: u64 = 0xc2b2_ae3d;
    const PRIME64_1: u64 = 0x9e37_79b1_85eb_ca87;
    const PRIME64_2: u64 = 0xc2b2_ae3d_27d4_eb4f;
    const PRIME64_3: u64 = 0x1656_67b1_9e37_79f9;
    const PRIME64_4: u64 = 0x85eb_ca77_c2b2_ae63;
    const PRIME64_5: u64 = 0x27d4_eb2f_1656_67c5;
    const STRIPE: usize = 64;
    const STRIPES_PER_BLOCK: usize = 16;
    const BLOCK: usize = STRIPE * STRIPES_PER_BLOCK;
    const SECRET: [u8; 192] = [
        0xb8, 0xfe, 0x6c, 0x39, 0x23, 0xa4, 0x4b, 0xbe, 0x7c, 0x01, 0x81, 0x2c, 0xf7, 0x21, 0xad,
        0x1c, 0xde, 0xd4, 0x6d, 0xe9, 0x83, 0x90, 0x97, 0xdb, 0x72, 0x40, 0xa4, 0xa4, 0xb7, 0xb3,
        0x67, 0x1f, 0xcb, 0x79, 0xe6, 0x4e, 0xcc, 0xc0, 0xe5, 0x78, 0x82, 0x5a, 0xd0, 0x7d, 0xcc,
        0xff, 0x72, 0x21, 0xb8, 0x08, 0x46, 0x74, 0xf7, 0x43, 0x24, 0x8e, 0xe0, 0x35, 0x90, 0xe6,
        0x81, 0x3a, 0x26, 0x4c, 0x3c, 0x28, 0x52, 0xbb, 0x91, 0xc3, 0x00, 0xcb, 0x88, 0xd0, 0x65,
        0x8b, 0x1b, 0x53, 0x2e, 0xa3, 0x71, 0x64, 0x48, 0x97, 0xa2, 0x0d, 0xf9, 0x4e, 0x38, 0x19,
        0xef, 0x46, 0xa9, 0xde, 0xac, 0xd8, 0xa8, 0xfa, 0x76, 0x3f, 0xe3, 0x9c, 0x34, 0x3f, 0xf9,
        0xdc, 0xbb, 0xc7, 0xc7, 0x0b, 0x4f, 0x1d, 0x8a, 0x51, 0xe0, 0x4b, 0xcd, 0xb4, 0x59, 0x31,
        0xc8, 0x9f, 0x7e, 0xc9, 0xd9, 0x78, 0x73, 0x64, 0xea, 0xc5, 0xac, 0x83, 0x34, 0xd3, 0xeb,
        0xc3, 0xc5, 0x81, 0xa0, 0xff, 0xfa, 0x13, 0x63, 0xeb, 0x17, 0x0d, 0xdd, 0x51, 0xb7, 0xf0,
        0xda, 0x49, 0xd3, 0x16, 0x55, 0x26, 0x29, 0xd4, 0x68, 0x9e, 0x2b, 0x16, 0xbe, 0x58, 0x7d,
        0x47, 0xa1, 0xfc, 0x8f, 0xf8, 0xb8, 0xd1, 0x7a, 0xd0, 0x31, 0xce, 0x45, 0xcb, 0x3a, 0x8f,
        0x95, 0x16, 0x04, 0x28, 0xaf, 0xd7, 0xfb, 0xca, 0xbb, 0x4b, 0x40, 0x7e,
    ];

    pub(super) fn xxh3(input: &[u8]) -> u64 {
        let len = input.len();
        match len {
            0 => avalanche64(secret_word(56) ^ secret_word(64)),
            1..=3 => {
                let bytes = [input[len - 1], len as u8, input[0], input[len / 2]];
                let mask = word32(&SECRET) ^ word32(&SECRET[4..]);
                avalanche64(u64::from(u32::from_le_bytes(bytes) ^ mask))
            }
            4..=8 => {
                let pair = (u64::from(word32(input)) << 32) | u64::from(word32(&input[len - 4..]));
                let mut hash = pair ^ secret_word(8) ^ secret_word(16);
                hash ^= hash.rotate_left(49) ^ hash.rotate_left(24);
                const MIX: u64 = 0x9fb2_1c65_1e98_df25;
                hash = hash.wrapping_mul(MIX);
                hash ^= (hash >> 35) + len as u64;
                hash = hash.wrapping_mul(MIX);
                hash ^ (hash >> 28)
            }
            9..=16 => {
                let lo = word64(input) ^ secret_word(24) ^ secret_word(32);
                let hi = word64(&input[len - 8..]) ^ secret_word(40) ^ secret_word(48);
                avalanche(
                    (len as u64)
                        .wrapping_add(lo.swap_bytes())
                        .wrapping_add(hi)
                        .wrapping_add(fold(lo, hi)),
                )
            }
            17..=128 => {
                let mut hash = length_seed(len);
                for pair in 0..len.div_ceil(32) {
                    hash = hash.wrapping_add(mix(&input[16 * pair..], 32 * pair));
                    hash = hash.wrapping_add(mix(&input[len - 16 * (pair + 1)..], 32 * pair + 16));
                }
                avalanche(hash)
            }
            129..=240 => {
                let mut hash = length_seed(len);
                let mut blocks = input.chunks_exact(16);
                for (index, bytes) in blocks.by_ref().take(8).enumerate() {
                    hash = hash.wrapping_add(mix(bytes, 16 * index));
                }
                hash = avalanche(hash).wrapping_add(mix(&input[len - 16..], 119));
                for (index, bytes) in blocks.enumerate() {
                    hash = hash.wrapping_add(mix(bytes, 16 * index + 3));
                }
                avalanche(hash)
            }
            _ => hash_long(input),
        }
    }

    fn hash_long(input: &[u8]) -> u64 {
        let mut lanes = [
            PRIME32_3, PRIME64_1, PRIME64_2, PRIME64_3, PRIME64_4, PRIME32_2, PRIME64_5, PRIME32_1,
        ];
        // Process the final stripe separately, with its own secret offset.
        let leading = &input[..input.len() - 1];
        let mut blocks = leading.chunks_exact(BLOCK);
        for block in &mut blocks {
            for (index, stripe) in block.chunks_exact(STRIPE).enumerate() {
                accumulate(&mut lanes, stripe, index * 8);
            }
            for (index, lane) in lanes.iter_mut().enumerate() {
                *lane =
                    (*lane ^ (*lane >> 47) ^ secret_word(128 + index * 8)).wrapping_mul(PRIME32_1);
            }
        }
        for (index, stripe) in blocks.remainder().chunks_exact(STRIPE).enumerate() {
            accumulate(&mut lanes, stripe, index * 8);
        }
        accumulate(&mut lanes, &input[input.len() - STRIPE..], 121);
        let mut hash = length_seed(input.len());
        for (index, pair) in lanes.chunks_exact(2).enumerate() {
            let offset = 11 + 16 * index;
            hash = hash.wrapping_add(fold(
                pair[0] ^ secret_word(offset),
                pair[1] ^ secret_word(offset + 8),
            ));
        }
        avalanche(hash)
    }

    fn accumulate(lanes: &mut [u64; 8], stripe: &[u8], secret_offset: usize) {
        for (index, word) in stripe.chunks_exact(8).enumerate() {
            let data = word64(word);
            let keyed = data ^ secret_word(secret_offset + 8 * index);
            lanes[index ^ 1] = lanes[index ^ 1].wrapping_add(data);
            lanes[index] = lanes[index].wrapping_add((keyed & u64::from(u32::MAX)) * (keyed >> 32));
        }
    }

    fn mix(input: &[u8], offset: usize) -> u64 {
        fold(
            word64(input) ^ secret_word(offset),
            word64(&input[8..]) ^ secret_word(offset + 8),
        )
    }

    fn fold(lo: u64, hi: u64) -> u64 {
        let product = u128::from(lo) * u128::from(hi);
        (product as u64) ^ ((product >> 64) as u64)
    }

    fn length_seed(len: usize) -> u64 {
        (len as u64).wrapping_mul(PRIME64_1)
    }

    fn secret_word(offset: usize) -> u64 {
        word64(&SECRET[offset..])
    }

    fn word32(input: &[u8]) -> u32 {
        u32::from_le_bytes(input[..4].try_into().expect("four bytes"))
    }

    fn word64(input: &[u8]) -> u64 {
        u64::from_le_bytes(input[..8].try_into().expect("eight bytes"))
    }

    fn avalanche(hash: u64) -> u64 {
        let mixed = (hash ^ (hash >> 37)).wrapping_mul(0x1656_6791_9e37_79f9);
        mixed ^ (mixed >> 32)
    }

    fn avalanche64(hash: u64) -> u64 {
        let mixed = (hash ^ (hash >> 33)).wrapping_mul(PRIME64_2);
        let mixed = (mixed ^ (mixed >> 29)).wrapping_mul(PRIME64_3);
        mixed ^ (mixed >> 32)
    }
}
