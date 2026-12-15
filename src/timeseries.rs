use std::collections::{BTreeMap, BTreeSet, btree_map::Entry};

use bytes::{Buf, BufMut, Bytes};

use crate::command::timeseries::{
    Aggregate, Filters, Labels, MAX_TIME, Multi, Policy, Range, Selection, SeriesCommand, Settings,
    Stamp, TimeSeriesCommand,
};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit};
use crate::resp::{Reply, general_float};
use crate::storage::{Root, StorageError, Txn, Value};

const MAX_SAMPLES: usize = 4096;
const MAX_LABELS: usize = 64;
const MAX_LABEL_BYTES: usize = 32 * 1024;
const HEADER: usize = 23;
const MAX_RULES: usize = 16;
const MAX_LINK_BYTES: usize = 32 * 1024;
const OLD_COMPACTION_DELETE: &str = "ERR Invalid argument: When a series has compactions, deleting samples or compaction buckets beyond the series retention period is not possible";

const MISSING: &str = "ERR key does not exist";
const MISSING_TS: &str = "ERR the key is not a TSDB key";
const WRONG_TYPE: &str =
    "ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value";

type Sample = (u64, f64);

#[derive(Clone, PartialEq, Eq)]
struct Link {
    key: Bytes,
    id: u64,
}

#[derive(Clone)]
struct Rule {
    target: Link,
    aggregate: Aggregate,
    width: u64,
    align: u64,
    initialized: bool,
}

impl Rule {
    fn bucket(&self, at: u64) -> u64 {
        bucket(at, self.width, self.align % self.width)
    }
}

#[derive(Clone)]
struct Series {
    retention: u64,
    chunk: u64,
    compressed: bool,
    policy: Policy,
    labels: Labels,
    samples: BTreeMap<u64, f64>,
    source: Option<Link>,
    rules: BTreeMap<Bytes, Rule>,
}

impl Default for Series {
    fn default() -> Self {
        Self {
            retention: 0,
            chunk: 1024,
            compressed: false,
            policy: Policy::Block,
            labels: Labels::new(),
            samples: BTreeMap::new(),
            source: None,
            rules: BTreeMap::new(),
        }
    }
}

impl Series {
    fn configure(&mut self, settings: Settings) {
        self.retention = settings.retention.unwrap_or(self.retention);
        self.chunk = settings.chunk.unwrap_or(self.chunk);
        self.compressed = settings.compressed.unwrap_or(self.compressed);
        self.policy = settings.policy.unwrap_or(self.policy);
        if let Some(labels) = settings.labels {
            self.labels = labels;
        }
    }

    fn latest(&self) -> Option<Sample> {
        self.samples
            .last_key_value()
            .map(|(&at, &value)| (at, value))
    }

    fn cutoff(&self) -> u64 {
        if self.retention == 0 {
            0
        } else {
            self.latest()
                .map_or(0, |(at, _)| at.saturating_sub(self.retention))
        }
    }

    fn put_sample(&mut self, at: u64, value: f64, policy: Policy) -> Result<bool, Reply> {
        if self.samples.len() == MAX_SAMPLES
            && self.retention != 0
            && !self.samples.contains_key(&at)
        {
            let last = self.latest().map_or(at, |(ts, _)| at.max(ts));
            let cutoff = last.saturating_sub(self.retention);
            self.samples.retain(|&ts, _| ts >= cutoff);
        }
        let full = self.samples.len() == MAX_SAMPLES;
        match self.samples.entry(at) {
            Entry::Vacant(entry) => {
                if full {
                    return Err(limit());
                }
                entry.insert(value);
                Ok(true)
            }
            Entry::Occupied(mut entry) => {
                let old = *entry.get();
                let next = match policy {
                    Policy::Block => {
                        return Err(Reply::error(
                            "ERR Error at upsert, update is not supported when DUPLICATE_POLICY is set to BLOCK mode",
                        ));
                    }
                    Policy::First => return Ok(false),
                    Policy::Last => value,
                    Policy::Min => old.min(value),
                    Policy::Max => old.max(value),
                    Policy::Sum => old + value,
                };
                if !next.is_finite() {
                    return Err(Reply::error("ERR invalid value"));
                }
                entry.insert(next);
                Ok(next.to_bits() != old.to_bits())
            }
        }
    }

    fn encode(&self) -> Bytes {
        let mut out = Vec::new();
        out.put_u8(if self.source.is_some() || !self.rules.is_empty() {
            2
        } else {
            1
        });
        out.put_u64(self.retention);
        out.put_u64(self.chunk);
        out.put_u8(u8::from(self.compressed));
        out.put_u8(self.policy as u8);
        out.put_u16(self.labels.len() as u16);
        out.put_u16(self.samples.len() as u16);
        if self.source.is_some() || !self.rules.is_empty() {
            let length_offset = out.len();
            out.put_u16(0);
            out.put_u8(u8::from(self.source.is_some()));
            if let Some(source) = &self.source {
                write_link(&mut out, source);
            }
            out.put_u8(self.rules.len() as u8);
            for rule in self.rules.values() {
                write_link(&mut out, &rule.target);
                out.put_u8(rule.aggregate as u8);
                out.put_u64(rule.width);
                out.put_u64(rule.align);
                out.put_u8(u8::from(rule.initialized));
            }
            let length = (out.len() - length_offset - 2) as u16;
            out[length_offset..length_offset + 2].copy_from_slice(&length.to_be_bytes());
        }
        for (name, value) in &self.labels {
            for part in [name, value] {
                out.put_u16(part.len() as u16);
                out.put_slice(part);
            }
        }
        let mut preceding = (0, 0);
        for (&at, &value) in &self.samples {
            let bits = value.to_bits();
            if self.compressed {
                put_varint(&mut out, at - preceding.0);
                put_varint(&mut out, bits ^ preceding.1);
                preceding = (at, bits);
            } else {
                out.put_u64(at);
                out.put_u64(bits);
            }
        }
        out.into()
    }

    fn decode(mut data: Bytes) -> Result<Self, StorageError> {
        if data.len() < HEADER {
            return Err(StorageError::Format);
        }
        let version = data.get_u8();
        if !matches!(version, 1 | 2) {
            return Err(StorageError::Format);
        }
        let retention = data.get_u64();
        let chunk = data.get_u64();
        let compressed = match data.get_u8() {
            0 => false,
            1 => true,
            _ => return Err(StorageError::Format),
        };
        let policy = *Policy::ALL
            .get(data.get_u8() as usize)
            .ok_or(StorageError::Format)?;
        let labels_count = usize::from(data.get_u16());
        let samples_count = usize::from(data.get_u16());
        if !(1..=MAX_TIME).contains(&chunk)
            || labels_count > MAX_LABELS
            || samples_count > MAX_SAMPLES
        {
            return Err(StorageError::Format);
        }
        let mut series = Self {
            retention,
            chunk,
            compressed,
            policy,
            ..Self::default()
        };
        if version == 2 {
            let mut links = label_part(&mut data)?;
            read_rules(&mut links, &mut series)?;
            if !links.is_empty() {
                return Err(StorageError::Format);
            }
        }
        let initial_size = data.len();
        for _ in 0..labels_count {
            let name = label_part(&mut data)?;
            let value = label_part(&mut data)?;
            if series.labels.insert(name, value).is_some() {
                return Err(StorageError::Format);
            }
        }
        if initial_size - data.len() > MAX_LABEL_BYTES + 4 * MAX_LABELS {
            return Err(StorageError::Format);
        }
        let mut preceding = (0u64, 0u64);
        for index in 0..samples_count {
            let (at, bits) = if compressed {
                (
                    preceding
                        .0
                        .checked_add(get_varint(&mut data)?)
                        .ok_or(StorageError::Format)?,
                    preceding.1 ^ get_varint(&mut data)?,
                )
            } else if data.len() >= 16 {
                (data.get_u64(), data.get_u64())
            } else {
                return Err(StorageError::Format);
            };
            let value = f64::from_bits(bits);
            if at > MAX_TIME || index > 0 && at <= preceding.0 || !value.is_finite() {
                return Err(StorageError::Format);
            }
            preceding = (at, bits);
            series.samples.insert(at, value);
        }
        if !data.is_empty() {
            return Err(StorageError::Format);
        }
        Ok(series)
    }

    fn info(&self, source: Option<Bytes>, rules: Vec<Reply>) -> Reply {
        let first = self
            .samples
            .range(self.cutoff()..)
            .next()
            .map_or(0, |(&at, _)| at);
        let last = self.latest().map_or(0, |(at, _)| at);
        let chunks = (self.samples.len() as u64).div_ceil(self.chunk);
        let labels = label_reply(&self.labels, &Selection::All);
        Reply::Array(
            [
                (
                    "totalSamples",
                    Reply::Integer(chunks.saturating_mul(self.chunk).min(MAX_TIME) as i64),
                ),
                ("memoryUsage", Reply::Integer(0)),
                ("firstTimestamp", Reply::Integer(first as i64)),
                ("lastTimestamp", Reply::Integer(last as i64)),
                ("retentionTime", Reply::Integer(self.retention as i64)),
                ("chunkCount", Reply::Integer(chunks as i64)),
                ("chunkSize", Reply::Integer(self.chunk as i64)),
                (
                    "chunkType",
                    Reply::Simple(if self.compressed {
                        "compressed"
                    } else {
                        "uncompressed"
                    }),
                ),
                ("duplicatePolicy", Reply::Simple(self.policy.name())),
                ("labels", labels),
                ("sourceKey", source.map_or(Reply::RawNull, Reply::bulk)),
                ("rules", Reply::Array(rules)),
            ]
            .into_iter()
            .flat_map(|(name, value)| [Reply::Simple(name), value])
            .collect(),
        )
    }

    fn range(&self, range: &Range, budget: usize) -> Result<Vec<Sample>, Reply> {
        let mut samples = self.range_forward(range, budget)?;
        if range.reverse {
            samples.reverse();
        }
        Ok(samples)
    }

    fn range_forward(&self, range: &Range, budget: usize) -> Result<Vec<Sample>, Reply> {
        let start = range.from.max(self.cutoff());
        if start > range.to {
            return Ok(Vec::new());
        }
        let rows = self
            .samples
            .range(start..=range.to)
            .filter(|(at, v)| {
                (range.timestamps.is_empty() || range.timestamps.contains(at))
                    && range.values.is_none_or(|(lo, hi)| lo <= **v && **v <= hi)
            })
            .map(|(&at, &v)| (at, v));
        let Some((kind, width)) = range.aggregate else {
            let limit = range.count.min(budget);
            return Ok(rows.take(limit).collect());
        };

        let align = range.align % width;
        let mut buckets = BTreeMap::<u64, Vec<f64>>::new();
        let input_limit = if range.empty {
            usize::MAX
        } else {
            range.count.saturating_add(1)
        };
        for (at, value) in rows.take(input_limit) {
            let bucket = bucket(at, width, align);
            buckets.entry(bucket).or_default().push(value);
        }
        let Some((&first, _)) = buckets.first_key_value() else {
            return Ok(Vec::new());
        };
        let last = *buckets.last_key_value().unwrap().0;
        let shift = match range.stamp {
            Stamp::Start => 0,
            Stamp::Mid => width / 2,
            Stamp::End => width,
        };
        let cap = range.count.min(budget);
        if !range.empty {
            let entries = buckets.into_iter().map(|(at, points)| {
                (
                    at.saturating_add(shift).min(MAX_TIME),
                    reduce(kind, &points),
                )
            });
            return Ok(entries.take(cap).collect());
        }
        // A bucket clipped at timestamp zero can have a shorter first interval.
        let next = |at| {
            if at == 0 && align > 0 {
                align
            } else {
                at + width
            }
        };
        let count = if first == 0 && align > 0 {
            2 + (last.saturating_sub(align) / width)
        } else {
            1 + (last - first) / width
        };
        let count = if first == last { 1 } else { count };
        if count.min(range.count as u64) > budget as u64 {
            return Err(limit());
        }
        let wanted = cap.min(count as usize);
        let mut out = Vec::with_capacity(wanted);
        let mut at = first;
        for index in 0..wanted {
            let value = buckets
                .get(&at)
                .map_or_else(|| reduce(kind, &[]), |points| reduce(kind, points));
            out.push((at.saturating_add(shift).min(MAX_TIME), value));
            if index + 1 < wanted {
                at = next(at);
            }
        }
        Ok(out)
    }
}

fn bucket(at: u64, width: u64, alignment: u64) -> u64 {
    if at < alignment {
        0
    } else {
        at - (at - alignment) % width
    }
}

fn write_link(value: &mut Vec<u8>, link: &Link) {
    value.put_u16(link.key.len() as u16);
    value.put_slice(&link.key);
    value.put_u64(link.id);
}

fn read_link(data: &mut Bytes) -> Result<Link, StorageError> {
    let key = label_part(data)?;
    if data.len() < 8 || key.len() > MAX_LINK_BYTES {
        return Err(StorageError::Format);
    }
    let id = data.get_u64();
    if id == 0 {
        return Err(StorageError::Format);
    }
    Ok(Link { key, id })
}

fn read_rules(data: &mut Bytes, series: &mut Series) -> Result<(), StorageError> {
    if data.len() > MAX_LINK_BYTES + MAX_RULES * 28 + 12 || data.is_empty() {
        return Err(StorageError::Format);
    }
    series.source = match data.get_u8() {
        0 => None,
        1 => Some(read_link(data)?),
        _ => return Err(StorageError::Format),
    };
    if data.is_empty() {
        return Err(StorageError::Format);
    }
    let count = usize::from(data.get_u8());
    if count > MAX_RULES || series.source.is_some() && count > 0 {
        return Err(StorageError::Format);
    }
    for _ in 0..count {
        let target = read_link(data)?;
        if data.len() < 18 {
            return Err(StorageError::Format);
        }
        let aggregate = *Aggregate::ALL
            .get(data.get_u8() as usize)
            .ok_or(StorageError::Format)?;
        let width = data.get_u64();
        let align = data.get_u64();
        let initialized = match data.get_u8() {
            0 => false,
            1 => true,
            _ => return Err(StorageError::Format),
        };
        if !(1..=MAX_TIME).contains(&width)
            || align > MAX_TIME
            || series.rules.contains_key(&target.key)
        {
            return Err(StorageError::Format);
        }
        series.rules.insert(
            target.key.clone(),
            Rule {
                target,
                aggregate,
                width,
                align,
                initialized,
            },
        );
    }
    if series.rules.keys().map(Bytes::len).sum::<usize>() > MAX_LINK_BYTES {
        return Err(StorageError::Format);
    }
    Ok(())
}

fn reduce(kind: Aggregate, points: &[f64]) -> f64 {
    use Aggregate::*;
    let total: f64 = points.iter().copied().sum();
    let count = points.len() as f64;
    let minimum = || points.iter().copied().reduce(f64::min).unwrap_or(f64::NAN);
    let maximum = || points.iter().copied().reduce(f64::max).unwrap_or(f64::NAN);
    match kind {
        Avg => total / count,
        Sum => total,
        Min => minimum(),
        Max => maximum(),
        Range => maximum() - minimum(),
        Count => count,
        First => points.first().copied().unwrap_or(f64::NAN),
        Last => points.last().copied().unwrap_or(f64::NAN),
        StdP | StdS | VarP | VarS => {
            let divisor = if matches!(kind, StdS | VarS) {
                count - 1.0
            } else {
                count
            };
            let average = total / count;
            let variance = if points.is_empty() {
                f64::NAN
            } else if divisor == 0.0 {
                0.0
            } else {
                points.iter().map(|v| (v - average).powi(2)).sum::<f64>() / divisor
            };
            if matches!(kind, StdP | StdS) {
                variance.sqrt()
            } else {
                variance
            }
        }
    }
}

fn label_part(data: &mut Bytes) -> Result<Bytes, StorageError> {
    if data.len() < 2 {
        return Err(StorageError::Format);
    }
    let len = usize::from(data.get_u16());
    if data.len() < len {
        return Err(StorageError::Format);
    }
    Ok(data.split_to(len))
}

fn put_varint(out: &mut Vec<u8>, mut value: u64) {
    while value >= 128 {
        out.put_u8((value as u8) | 128);
        value >>= 7;
    }
    out.put_u8(value as u8);
}

fn get_varint(input: &mut Bytes) -> Result<u64, StorageError> {
    let mut value = 0;
    for offset in (0..64).step_by(7) {
        if input.is_empty() {
            return Err(StorageError::Format);
        }
        let byte = input.get_u8();
        if offset == 63 && byte > 1 {
            return Err(StorageError::Format);
        }
        value |= u64::from(byte & 127) << offset;
        if byte & 128 == 0 {
            return Ok(value);
        }
    }
    Err(StorageError::Format)
}

fn limit() -> Reply {
    Reply::error("ERR Kvslate time-series work limit exceeded")
}

fn old_timestamp() -> Reply {
    Reply::error("ERR Timestamp is older than retention")
}

fn sample_reply((at, value): Sample) -> Reply {
    let text = if value.is_nan() {
        "nan".into()
    } else if value.is_infinite() {
        value.to_string()
    } else {
        general_float(value)
    };
    Reply::Array(vec![Reply::Integer(at as i64), Reply::RawDouble(text)])
}

fn samples_reply(samples: impl IntoIterator<Item = Sample>) -> Reply {
    Reply::Array(samples.into_iter().map(sample_reply).collect())
}

fn label_pair(name: Bytes, value: Option<&Bytes>) -> Reply {
    Reply::Array(vec![
        Reply::bulk(name),
        value
            .filter(|value| !value.is_empty())
            .map_or(Reply::RawNull, |value| Reply::bulk(value.clone())),
    ])
}

fn label_reply(labels: &Labels, select: &Selection) -> Reply {
    Reply::Array(match select {
        Selection::None => Vec::new(),
        Selection::All => labels
            .iter()
            .map(|(key, value)| label_pair(key.clone(), Some(value)))
            .collect(),
        Selection::Selected(keys) => keys
            .iter()
            .map(|key| label_pair(key.clone(), labels.get(key)))
            .collect(),
    })
}

pub(crate) fn detached(data: Bytes) -> Result<Bytes, StorageError> {
    if data.first() == Some(&1) {
        // Ordinary roots can move without decoding the bounded sample payload.
        return Ok(data);
    }
    let mut series = Series::decode(data)?;
    series.source = None;
    series.rules.clear();
    Ok(series.encode())
}

pub(crate) fn validate_portable(data: Bytes) -> Result<(), StorageError> {
    if data.first() != Some(&1) {
        return Err(StorageError::Format);
    }
    Series::decode(data).map(|_| ())
}

fn payload(root: &Root) -> Result<Option<Series>, StorageError> {
    match &root.value {
        Value::TimeSeries(data) => Series::decode(data.clone()).map(Some),
        _ => Ok(None),
    }
}

fn save(
    txn: &Txn,
    key: &[u8],
    previous: Option<&Root>,
    live: Option<&Root>,
    series: &Series,
) -> Result<(), StorageError> {
    txn.replace_root(
        key,
        previous,
        Some(&Root {
            deadline: live.and_then(|root| root.deadline),
            value: Value::TimeSeries(series.encode()),
        }),
    )
}

fn labels_fit(settings: &Settings) -> bool {
    settings.labels.as_ref().is_none_or(|labels| {
        labels.len() <= MAX_LABELS
            && labels
                .iter()
                .map(|(name, value)| name.len() + value.len())
                .sum::<usize>()
                <= MAX_LABEL_BYTES
    })
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    command: TimeSeriesCommand,
    now: i64,
    work: &WorkBudget,
) -> Result<Effects, StorageError> {
    let reply = match command {
        TimeSeriesCommand::Single(key, command) => single(txn, &key, command, now, work).await?,
        TimeSeriesCommand::AddMany(inputs) => add_many(txn, inputs, now, work).await?,
        TimeSeriesCommand::CreateRule {
            source,
            target,
            aggregate,
            width,
            align,
        } => create_rule(txn, now, source, target, aggregate, width, align).await?,
        TimeSeriesCommand::Multi(query) => multi(txn, query, now, work).await?,
    };
    Ok(reply.into())
}

async fn single(
    txn: &Txn,
    key: &[u8],
    command: SeriesCommand,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    use SeriesCommand::*;
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let series = live.map(payload).transpose()?.flatten();
    if series.is_none()
        && let Some(error) = match &command {
            Create(_) | Add { .. } if live.is_none() => None,
            Get | Range(_) | Alter(_) => Some(MISSING),
            Info if live.is_none() => Some(MISSING_TS),
            Del(_, _) if live.is_none() => Some("ERR NotFound: "),
            _ => Some(WRONG_TYPE),
        }
    {
        return Ok(Reply::error(error));
    }
    let existed = series.is_some();
    let mut series = series.unwrap_or_default();
    let reply = match command {
        Create(settings) => {
            if existed {
                return Ok(Reply::error("ERR key already exists"));
            }
            if !labels_fit(&settings) {
                return Ok(limit());
            }
            series.configure(settings);
            save(txn, key, previous.as_ref(), live, &series)?;
            Reply::Simple("OK")
        }
        Alter(settings) => {
            if !labels_fit(&settings) {
                return Ok(limit());
            }
            series.configure(settings);
            save(txn, key, previous.as_ref(), live, &series)?;
            Reply::Simple("OK")
        }
        Add {
            at,
            mut value,
            settings,
            duplicate,
            increment,
        } => {
            if !labels_fit(&settings) {
                return Ok(limit());
            }
            if !existed {
                series.configure(settings);
            }
            let at = at.unwrap_or(now.max(0) as u64);
            let policy = if increment {
                if let Some((latest, old)) = series.latest() {
                    if at < latest {
                        return Ok(Reply::error(
                            "ERR timestamp must be equal to or higher than the maximum existing timestamp",
                        ));
                    }
                    value += old;
                    if !value.is_finite() {
                        return Ok(Reply::error("ERR invalid value"));
                    }
                }
                Policy::Last
            } else {
                duplicate.unwrap_or(series.policy)
            };
            if at < series.cutoff() {
                return Ok(old_timestamp());
            }
            let before = series.latest().map(|(at, _)| at);
            match series.put_sample(at, value, policy) {
                Ok(changed) => {
                    if changed {
                        let change = Change::upsert(before, at);
                        let mut plan = RulePlan::new(now, work, series.samples.len());
                        if let Err(error) = plan.apply(txn, key, &mut series, &change).await? {
                            return Ok(error);
                        }
                        save(txn, key, previous.as_ref(), live, &series)?;
                        plan.commit(txn)?;
                    }
                    Reply::Integer(at as i64)
                }
                Err(reply) => reply,
            }
        }
        Get => samples_reply(series.latest()),
        Info => {
            let source = active_source(txn, key, &series, now).await?;
            let mut rules = Vec::new();
            for rule in series.rules.values() {
                if target_link_live(txn, key, rule, now).await? {
                    rules.push(Reply::Array(vec![
                        Reply::bulk(rule.target.key.clone()),
                        Reply::Integer(rule.width as i64),
                        Reply::Simple(rule.aggregate.name()),
                        Reply::Integer(rule.align as i64),
                    ]));
                }
            }
            series.info(source, rules)
        }
        Range(range) => match series.range(&range, work.rows as usize) {
            Ok(samples) => samples_reply(samples),
            Err(error) => error,
        },
        Del(from, to) => {
            let before = series.latest().map(|(at, _)| at);
            let cutoff = series.cutoff();
            let count = series.samples.len();
            series.samples.retain(|&at, _| at < from || at > to);
            let removed = count - series.samples.len();
            let change = Change {
                before,
                bounds: Some((from, to)),
                delete_cutoff: Some(cutoff),
                timestamps: BTreeSet::new(),
                changed: removed != 0,
            };
            let mut plan = RulePlan::new(now, work, count);
            if let Err(error) = plan.apply(txn, key, &mut series, &change).await? {
                return Ok(error);
            }
            if removed != 0 {
                save(txn, key, previous.as_ref(), live, &series)?;
                plan.commit(txn)?;
            }
            Reply::Integer(removed as i64)
        }
    };
    if reply.encoded_upper_bound() > work.reply_bytes {
        Ok(reply_limit())
    } else {
        Ok(reply)
    }
}

struct Staged {
    prior: Root,
    series: Series,
    cutoff: u64,
    changed: Change,
}

async fn add_many(
    txn: &Txn,
    inputs: Vec<(Bytes, u64, f64)>,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let mut working = BTreeMap::<Bytes, Result<Staged, &'static str>>::new();
    let mut rows = inputs.len();
    let mut bytes = inputs.iter().map(|(key, _, _)| key.len()).sum::<usize>();
    let mut replies = Vec::with_capacity(rows);
    for (key, at, value) in inputs {
        let entry = match working.entry(key) {
            Entry::Occupied(entry) => entry.into_mut(),
            Entry::Vacant(entry) => {
                let state = if let Some(prior) = txn.load_live(entry.key(), now).await? {
                    if let Value::TimeSeries(data) = &prior.value {
                        bytes += data.len();
                        let series = Series::decode(data.clone())?;
                        rows += series.samples.len() + series.labels.len();
                        if rows > work.rows as usize || bytes > work.temporary_bytes {
                            return Ok(limit());
                        }
                        let cutoff = series.cutoff();
                        let changed = Change::new(series.latest().map(|(at, _)| at));
                        Ok(Staged {
                            prior,
                            series,
                            cutoff,
                            changed,
                        })
                    } else {
                        Err(WRONG_TYPE)
                    }
                } else {
                    Err(MISSING_TS)
                };
                entry.insert(state)
            }
        };
        let reply = match entry {
            Ok(state) => {
                if at < state.cutoff {
                    old_timestamp()
                } else {
                    match state.series.put_sample(at, value, state.series.policy) {
                        Ok(changed) => {
                            if changed {
                                state.changed.record(at);
                            }
                            Reply::Integer(at as i64)
                        }
                        Err(error) if error == limit() => return Ok(error),
                        Err(error) => error,
                    }
                }
            }
            Err(error) => Reply::error(*error),
        };
        replies.push(reply);
    }
    let reply = Reply::Array(replies);
    if reply.encoded_upper_bound() > work.reply_bytes {
        return Ok(reply_limit());
    }
    if working.len() > work.mutations as usize {
        return Ok(limit());
    }
    let mut plan = RulePlan::new(now, work, rows);
    for (key, result) in &mut working {
        if let Ok(state) = result
            && state.changed.changed
            && let Err(error) = plan
                .apply(txn, key, &mut state.series, &state.changed)
                .await?
        {
            return Ok(error);
        }
    }
    for (key, target) in &mut plan.destinations {
        if let Some(Ok(direct)) = working.get_mut(key)
            && direct.changed.changed
        {
            for (&at, value) in &target.updates {
                if let Some(value) = value {
                    if let Err(error) = direct.series.put_sample(at, *value, Policy::Last) {
                        return Ok(error);
                    }
                } else {
                    direct.series.samples.remove(&at);
                }
            }
            target.skip_save = true;
        }
    }
    for (key, item) in working {
        if let Ok(state) = item
            && state.changed.changed
        {
            save(
                txn,
                &key,
                Some(&state.prior),
                Some(&state.prior),
                &state.series,
            )?;
        }
    }
    plan.commit(txn)?;
    Ok(reply)
}

async fn live_series(
    txn: &Txn,
    key: &[u8],
    now: i64,
) -> Result<Option<(Root, Series)>, StorageError> {
    let Some(root) = txn.load_live(key, now).await? else {
        return Ok(None);
    };
    Ok(payload(&root)?.map(|series| (root, series)))
}

async fn load_links(txn: &Txn, key: &[u8], now: i64) -> Result<Option<Series>, StorageError> {
    let Some(Root {
        value: Value::TimeSeries(mut data),
        ..
    }) = txn.load_live(key, now).await?
    else {
        return Ok(None);
    };
    if data.len() < HEADER {
        return Err(StorageError::Format);
    }
    let mut links = Series::default();
    match data[0] {
        1 => {}
        2 => {
            data.advance(HEADER);
            let mut data = label_part(&mut data)?;
            read_rules(&mut data, &mut links)?;
            if !data.is_empty() {
                return Err(StorageError::Format);
            }
        }
        _ => return Err(StorageError::Format),
    }
    Ok(Some(links))
}

async fn target_link_live(
    txn: &Txn,
    key: &[u8],
    rule: &Rule,
    now: i64,
) -> Result<bool, StorageError> {
    Ok(load_links(txn, &rule.target.key, now)
        .await?
        .is_some_and(|target| {
            target.source.is_some_and(|upstream| {
                upstream.key.as_ref() == key && upstream.id == rule.target.id
            })
        }))
}

async fn active_target(
    txn: &Txn,
    source: &[u8],
    rule: &Rule,
    now: i64,
) -> Result<Option<(Root, Series)>, StorageError> {
    Ok(live_series(txn, &rule.target.key, now)
        .await?
        .filter(|(_, target)| {
            target.source.as_ref().is_some_and(|upstream| {
                upstream.key.as_ref() == source && upstream.id == rule.target.id
            })
        }))
}

async fn active_source(
    txn: &Txn,
    key: &[u8],
    series: &Series,
    now: i64,
) -> Result<Option<Bytes>, StorageError> {
    if let Some(source) = &series.source
        && let Some(upstream) = load_links(txn, &source.key, now).await?
        && upstream
            .rules
            .get(key)
            .is_some_and(|rule| rule.target.id == source.id)
    {
        return Ok(Some(source.key.clone()));
    }
    Ok(None)
}

async fn create_rule(
    txn: &Txn,
    now: i64,
    source: Bytes,
    target: Bytes,
    aggregate: Aggregate,
    width: u64,
    align: u64,
) -> Result<Reply, StorageError> {
    if source == target {
        return Ok(Reply::error(
            "ERR the source key and destination key should be different",
        ));
    }
    let Some((source_root, mut upstream)) = live_series(txn, &source, now).await? else {
        return Ok(Reply::error(MISSING_TS));
    };
    let Some((target_root, mut downstream)) = live_series(txn, &target, now).await? else {
        return Ok(Reply::error(MISSING_TS));
    };
    if active_source(txn, &source, &upstream, now).await?.is_some() {
        return Ok(Reply::error("ERR the source key already has a source rule"));
    }
    if active_source(txn, &target, &downstream, now)
        .await?
        .is_some_and(|key| key != source)
    {
        return Ok(Reply::error(
            "ERR the destination key already has a src rule",
        ));
    }
    for rule in downstream.rules.values() {
        if target_link_live(txn, &target, rule, now).await? {
            return Ok(Reply::error(
                "ERR the destination key already has a dst rule",
            ));
        }
    }
    let mut live_rules = BTreeMap::new();
    for (key, rule) in upstream.rules {
        if key != target && target_link_live(txn, &source, &rule, now).await? {
            live_rules.insert(key, rule);
        }
    }
    if source.len() > MAX_LINK_BYTES
        || live_rules.len() == MAX_RULES
        || live_rules.keys().map(Bytes::len).sum::<usize>() + target.len() > MAX_LINK_BYTES
    {
        return Ok(limit());
    }
    let id = txn.allocate_generation().await?;
    upstream.source = None;
    live_rules.insert(
        target.clone(),
        Rule {
            target: Link {
                key: target.clone(),
                id,
            },
            aggregate,
            width,
            align,
            initialized: false,
        },
    );
    upstream.rules = live_rules;
    downstream.rules.clear();
    downstream.source = Some(Link {
        key: source.clone(),
        id,
    });
    save(
        txn,
        &source,
        Some(&source_root),
        Some(&source_root),
        &upstream,
    )?;
    save(
        txn,
        &target,
        Some(&target_root),
        Some(&target_root),
        &downstream,
    )?;
    Ok(Reply::Simple("OK"))
}

struct Change {
    before: Option<u64>,
    bounds: Option<(u64, u64)>,
    delete_cutoff: Option<u64>,
    timestamps: BTreeSet<u64>,
    changed: bool,
}

impl Change {
    fn new(before: Option<u64>) -> Self {
        Self {
            before,
            bounds: None,
            delete_cutoff: None,
            timestamps: BTreeSet::new(),
            changed: false,
        }
    }

    fn upsert(before: Option<u64>, at: u64) -> Self {
        let mut change = Self::new(before);
        change.record(at);
        change
    }

    fn record(&mut self, at: u64) {
        self.timestamps.insert(at);
        self.bounds = Some(
            self.bounds
                .map_or((at, at), |(lo, hi)| (lo.min(at), hi.max(at))),
        );
        self.changed = true;
    }
}

struct Downstream {
    root: Root,
    series: Series,
    updates: BTreeMap<u64, Option<f64>>,
    skip_save: bool,
}

struct RulePlan<'a> {
    now: i64,
    budget: &'a WorkBudget,
    rows: usize,
    destinations: BTreeMap<Bytes, Downstream>,
}

impl<'a> RulePlan<'a> {
    fn new(now: i64, budget: &'a WorkBudget, rows: usize) -> Self {
        Self {
            now,
            budget,
            rows,
            destinations: BTreeMap::new(),
        }
    }

    async fn apply(
        &mut self,
        txn: &Txn,
        key: &[u8],
        source: &mut Series,
        change: &Change,
    ) -> Result<Result<(), Reply>, StorageError> {
        let Some((first, last)) = change.bounds else {
            return Ok(Ok(()));
        };
        let latest = source.latest().map(|(at, _)| at);
        for rule in source.rules.values_mut() {
            let Some((root, mut target)) = active_target(txn, key, rule, self.now).await? else {
                continue;
            };
            let lower = rule.bucket(first);
            let upper = rule.bucket(last);
            if change.delete_cutoff.is_some_and(|cutoff| lower < cutoff) {
                return Ok(Err(Reply::error(OLD_COMPACTION_DELETE)));
            }
            if !change.changed {
                continue;
            }
            self.rows += source.samples.len() + target.samples.len() + 1;
            if self.rows > self.budget.rows as usize
                || self.destinations.len() >= self.budget.mutations as usize
            {
                return Ok(Err(limit()));
            }
            let old_open = change.before.map_or(0, |at| rule.bucket(at));
            let open = latest.map_or(0, |at| rule.bucket(at));
            let changed_buckets = change
                .timestamps
                .iter()
                .map(|&at| rule.bucket(at))
                .collect::<BTreeSet<_>>();
            let affects = |at| {
                if change.delete_cutoff.is_some() {
                    lower <= at && at <= upper
                } else {
                    changed_buckets.contains(&at)
                }
            };
            let mut buckets = BTreeMap::<u64, Vec<f64>>::new();
            for (&at, &value) in &source.samples {
                let at = rule.bucket(at);
                if at < open && (!rule.initialized || at >= old_open || affects(at)) {
                    buckets.entry(at).or_default().push(value);
                }
            }
            let mut updates = BTreeMap::new();
            if change.delete_cutoff.is_some() {
                target.samples.retain(|&at, _| {
                    let remove = affects(at)
                        && rule.bucket(at) == at
                        && at < old_open
                        && !buckets.contains_key(&at);
                    if remove {
                        updates.insert(at, None);
                    }
                    !remove
                });
            }
            let cutoff = target.cutoff();
            for (at, points) in buckets {
                if at < cutoff {
                    continue;
                }
                let value = reduce(rule.aggregate, &points);
                if !value.is_finite() {
                    return Ok(Err(Reply::error("ERR invalid value")));
                }
                match target.put_sample(at, value, Policy::Last) {
                    Ok(true) => {
                        updates.insert(at, Some(value));
                    }
                    Ok(false) => {}
                    Err(error) => return Ok(Err(error)),
                }
            }
            rule.initialized = true;
            if !updates.is_empty() {
                self.destinations.insert(
                    rule.target.key.clone(),
                    Downstream {
                        root,
                        series: target,
                        updates,
                        skip_save: false,
                    },
                );
            }
        }
        Ok(Ok(()))
    }

    fn commit(self, txn: &Txn) -> Result<(), StorageError> {
        for (key, target) in self.destinations {
            if !target.skip_save {
                save(
                    txn,
                    &key,
                    Some(&target.root),
                    Some(&target.root),
                    &target.series,
                )?;
            }
        }
        Ok(())
    }
}

fn matches_labels(filter: &Filters, labels: &Labels) -> bool {
    filter.equals.iter().all(|(name, values)| match values {
        None => !labels.contains_key(name),
        Some(values) => labels.get(name).is_some_and(|value| values.contains(value)),
    }) && filter.excludes.iter().all(|(name, values)| {
        labels
            .get(name)
            .is_some_and(|value| !values.contains(value))
            || !labels.contains_key(name) && !values.contains(&Bytes::new())
    })
}

#[derive(Default)]
struct Group {
    keys: Vec<Bytes>,
    points: BTreeMap<u64, Vec<f64>>,
}

fn make_group(
    (name, group): (Bytes, Group),
    label: &Bytes,
    method: Aggregate,
    selected: &Selection,
    reverse: bool,
) -> Reply {
    let mut group_name = label.to_vec();
    group_name.push(b'=');
    group_name.extend_from_slice(&name);
    let labels = match selected {
        Selection::None => Reply::Array(Vec::new()),
        Selection::Selected(_) => label_reply(&BTreeMap::from([(label.clone(), name)]), selected),
        Selection::All => {
            let sources = Bytes::from(
                group
                    .keys
                    .iter()
                    .map(Bytes::as_ref)
                    .collect::<Vec<_>>()
                    .join(&b','),
            );
            let reducer = Bytes::from_static(method.name().as_bytes());
            Reply::Array(vec![
                label_pair(label.clone(), Some(&name)),
                label_pair(Bytes::from_static(b"__reducer__"), Some(&reducer)),
                label_pair(Bytes::from_static(b"__source__"), Some(&sources)),
            ])
        }
    };
    let mut points: Vec<_> = group
        .points
        .into_iter()
        .map(|(at, values)| (at, reduce(method, &values)))
        .collect();
    if reverse {
        points.reverse();
    }
    Reply::Array(vec![Reply::bulk(group_name), labels, samples_reply(points)])
}

async fn multi(
    txn: &Txn,
    query: Multi,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let (filters, selection, range, group_by) = match query {
        Multi::Index(filters) => (filters, None, None, None),
        Multi::Get(filters, selection) => (filters, Some(selection), None, None),
        Multi::Range(filters, selection, range, group) => {
            (filters, Some(selection), Some(range), group)
        }
    };
    let mut scan = txn.scan_roots(None).await?;
    let mut rows = 0;
    let mut examined_bytes = 0;
    let mut reply_bytes = 16;
    let mut groups = BTreeMap::<Bytes, Group>::new();
    let mut result = Vec::new();
    while let Some((key, _, data)) = scan.next().await? {
        rows += 1;
        examined_bytes += key.len() + data.len();
        if rows > work.rows as usize || examined_bytes > work.temporary_bytes {
            return Ok(limit());
        }
        let root = Root::decode(data)?;
        if !root.is_live(now) {
            continue;
        }
        let Some(series) = payload(&root)? else {
            continue;
        };
        rows += series.samples.len() + series.labels.len();
        if rows > work.rows as usize {
            return Ok(limit());
        }
        if !matches_labels(&filters, &series.labels) {
            continue;
        }
        let reply = if let Some(selection) = &selection {
            let points = if let Some(range) = &range {
                match series.range(range, work.rows as usize) {
                    Ok(points) => points,
                    Err(error) => return Ok(error),
                }
            } else {
                series.latest().into_iter().collect()
            };
            rows += points.len();
            if rows > work.rows as usize {
                return Ok(limit());
            }
            if let Some((label, _)) = &group_by {
                if let Some(value) = series.labels.get(label) {
                    let group = groups.entry(value.clone()).or_default();
                    group.keys.push(key);
                    for (at, value) in points {
                        group.points.entry(at).or_default().push(value);
                    }
                }
                continue;
            }
            Reply::Array(vec![
                Reply::bulk(key),
                label_reply(&series.labels, selection),
                samples_reply(points),
            ])
        } else {
            Reply::bulk(key)
        };
        reply_bytes += reply.encoded_upper_bound();
        if reply_bytes > work.reply_bytes {
            return Ok(reply_limit());
        }
        result.push(reply);
    }
    if let (Some((label, method)), Some(selection), Some(range)) = (group_by, selection, range) {
        for group in groups {
            let reply = make_group(group, &label, method, &selection, range.reverse);
            reply_bytes += reply.encoded_upper_bound();
            if reply_bytes > work.reply_bytes {
                return Ok(reply_limit());
            }
            result.push(reply);
        }
    }
    Ok(Reply::Array(result))
}
