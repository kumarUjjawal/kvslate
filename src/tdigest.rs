// Sketch math adapted from Apache Kvrocks 2.17.0 (Apache-2.0),
// src/types/tdigest.cc and src/types/tdigest.h.

use std::cmp::Ordering;
use std::collections::{BTreeMap, HashMap};
use std::f64::consts::TAU;

use bytes::{Buf, BufMut, Bytes};

use crate::command::tdigest::{MAX_COMPRESSION, Query, TDigestCommand};
use crate::keyspace::{Effects, Scope, WorkBudget, reply_limit};
use crate::resp::{Reply, general_float};
use crate::storage::{Root, StorageError, Txn, Value};

const MAX_NODES: usize = 4096;
const MAX_WEIGHT: i64 = i32::MAX as i64;
const HEADER: usize = 1 + 3 * 2 + 4 * 8;
const WRONG_TYPE: &str =
    "ERR Invalid argument: WRONGTYPE Operation against a key holding the wrong kind of value";

#[derive(Clone, Copy)]
struct Centroid {
    mean: f64,
    weight: i64,
}

struct Digest {
    compression: u16,
    centroids: Vec<Centroid>,
    pending: Vec<f64>,
    min: f64,
    max: f64,
    observations: i64,
    compressions: i64,
}

impl Digest {
    fn new(compression: u16) -> Self {
        Self {
            compression,
            centroids: Vec::new(),
            pending: Vec::new(),
            min: f64::MAX,
            max: f64::MIN,
            observations: 0,
            compressions: 0,
        }
    }

    fn capacity(&self) -> usize {
        (usize::from(self.compression) * 6 + 10).min(1024)
    }

    fn nodes(&self) -> usize {
        self.centroids.len() + self.pending.len()
    }

    fn merged_weight(&self) -> i64 {
        self.centroids.iter().map(|c| c.weight).sum()
    }

    fn weight(&self) -> i64 {
        self.merged_weight() + self.pending.len() as i64
    }

    fn encode(&self) -> Bytes {
        let mut out =
            Vec::with_capacity(HEADER + self.centroids.len() * 16 + self.pending.len() * 8);
        out.put_u8(1);
        out.put_u16(self.compression);
        out.put_u16(self.centroids.len() as u16);
        out.put_u16(self.pending.len() as u16);
        out.put_i64(self.observations);
        out.put_i64(self.compressions);
        out.put_f64(self.min);
        out.put_f64(self.max);
        for c in &self.centroids {
            out.put_f64(c.mean);
            out.put_i64(c.weight);
        }
        for value in &self.pending {
            out.put_f64(*value);
        }
        out.into()
    }

    fn decode(mut data: &[u8]) -> Result<Self, StorageError> {
        if data.len() < HEADER || data.get_u8() != 1 {
            return Err(StorageError::Format);
        }
        let mut digest = Self::new(data.get_u16());
        let centroids = usize::from(data.get_u16());
        let pending = usize::from(data.get_u16());
        if !(1..=MAX_COMPRESSION).contains(&digest.compression)
            || pending > digest.capacity()
            || centroids + pending > MAX_NODES
            || data.len() != HEADER - 7 + centroids * 16 + pending * 8
        {
            return Err(StorageError::Format);
        }
        digest.observations = data.get_i64();
        digest.compressions = data.get_i64();
        digest.min = data.get_f64();
        digest.max = data.get_f64();
        if digest.observations < 0
            || digest.compressions < 0
            || !digest.min.is_finite()
            || !digest.max.is_finite()
            || ((digest.min > digest.max) != (centroids + pending == 0))
        {
            return Err(StorageError::Format);
        }
        let mut weight = pending as i64;
        let mut previous = f64::MIN;
        for _ in 0..centroids {
            let centroid = Centroid {
                mean: data.get_f64(),
                weight: data.get_i64(),
            };
            if !centroid.mean.is_finite()
                || centroid.mean < previous
                || !(1..=MAX_WEIGHT - weight).contains(&centroid.weight)
            {
                return Err(StorageError::Format);
            }
            previous = centroid.mean;
            weight += centroid.weight;
            digest.centroids.push(centroid);
        }
        for _ in 0..pending {
            let sample = data.get_f64();
            if !sample.is_finite() {
                return Err(StorageError::Format);
            }
            digest.pending.push(sample);
        }
        if digest.observations > weight || (weight == 0) != (digest.observations == 0) {
            return Err(StorageError::Format);
        }
        Ok(digest)
    }

    fn add(&mut self, observations: Vec<f64>) {
        self.observations += observations.len() as i64;
        for value in &observations {
            self.min = self.min.min(*value);
            self.max = self.max.max(*value);
        }
        self.pending.extend(observations);
        if self.pending.len() > self.capacity() {
            self.compress();
        }
    }

    fn compress(&mut self) -> bool {
        if self.pending.is_empty() {
            return false;
        }
        // New unit centroids precede existing centroids at equal means.
        let mut inputs: Vec<_> = self
            .pending
            .drain(..)
            .map(|mean| Centroid { mean, weight: 1 })
            .collect();
        inputs.append(&mut self.centroids);
        self.centroids = compress(inputs, self.compression);
        self.compressions += 1;
        true
    }

    fn info(&self) -> Reply {
        let merged_weight = self.merged_weight();
        let pending = self.pending.len() as i64;
        Reply::Map(
            [
                ("Compression", self.compression.into()),
                ("Capacity", self.capacity() as i64),
                ("Merged nodes", self.centroids.len() as i64),
                ("Unmerged nodes", pending),
                ("Merged weight", merged_weight),
                ("Unmerged weight", pending),
                ("Observations", self.observations),
                ("Total compressions", self.compressions),
            ]
            .into_iter()
            .map(|(name, count)| (Reply::bulk(name), Reply::Integer(count)))
            .collect(),
        )
    }
}

fn compress(mut sorted: Vec<Centroid>, compression: u16) -> Vec<Centroid> {
    sorted.sort_by(|a, b| a.mean.partial_cmp(&b.mean).expect("finite means"));
    let total = sorted.iter().map(|c| c.weight).sum::<i64>() as f64;
    let scale = f64::from(compression.max(10)) / TAU;
    let mut seen = 0_i64;
    let mut limit = -1.0;
    let mut output: Vec<Centroid> = Vec::new();
    for c in sorted {
        if (seen + c.weight) as f64 <= limit {
            let last = output.last_mut().unwrap();
            last.weight += c.weight;
            let delta = c.mean - last.mean;
            if delta.is_finite() && (delta * c.weight as f64).is_finite() {
                last.mean += delta * c.weight as f64 / last.weight as f64;
            } else {
                let part = c.weight as f64 / last.weight as f64;
                last.mean = lerp(last.mean, c.mean, part);
            }
        } else {
            let k = scale * (2.0 * (seen as f64 / total) - 1.0).asin();
            let next = total * (((k + 1.0) / scale).sin() + 1.0) / 2.0;
            limit = if next <= limit { total } else { next };
            output.push(c);
        }
        seen += c.weight;
    }
    output
}

fn lerp(a: f64, b: f64, part: f64) -> f64 {
    let diff = b - a;
    if diff.is_finite() {
        a + part * diff
    } else {
        a * (1.0 - part) + b * part
    }
}

struct Distribution<'a> {
    digest: &'a Digest,
    // Ends of centroid rank intervals. Boundary ties preserve reference order.
    ends: Vec<i64>,
    weight: i64,
}

impl<'a> Distribution<'a> {
    fn new(digest: &'a Digest) -> Self {
        let mut weight = 0;
        let ends = digest
            .centroids
            .iter()
            .map(|c| {
                weight += c.weight;
                weight
            })
            .collect();
        Self {
            digest,
            ends,
            weight,
        }
    }

    fn before(&self, index: usize) -> i64 {
        if index == 0 { 0 } else { self.ends[index - 1] }
    }

    fn quantile(&self, q: f64) -> Result<f64, Reply> {
        if self.weight == 0 {
            return Ok(f64::NAN);
        }
        if !(0.0..=1.0).contains(&q) {
            return Err(invalid("invalid quantile or empty tdigest"));
        }
        let index = q * self.weight as f64;
        let d = self.digest;
        if index <= 1.0 {
            return Ok(d.min);
        }
        if index >= self.weight as f64 - 1.0 {
            return Ok(d.max);
        }
        let i = self.ends.partition_point(|&end| (end as f64) < index);
        let c = d.centroids[i];
        let half = c.weight as f64 / 2.0;
        let diff = index + half - self.ends[i] as f64;
        if c.weight == 1 && diff.abs() < 0.5 {
            return Ok(c.mean);
        }
        let estimate = if diff > 0.0 {
            if let Some(next) = d.centroids.get(i + 1) {
                lerp(c.mean, next.mean, diff / (half + next.weight as f64 / 2.0))
            } else {
                lerp(c.mean, d.max, diff / half)
            }
        } else if i == 0 {
            lerp(d.min, c.mean, index / half)
        } else {
            let previous = d.centroids[i - 1];
            let width = half + previous.weight as f64 / 2.0;
            lerp(previous.mean, c.mean, (diff + width) / width)
        };
        Ok(estimate)
    }

    fn cdf(&self, value: f64) -> f64 {
        let d = self.digest;
        let cs = &d.centroids;
        let total = self.weight as f64;
        if cs.is_empty() {
            return f64::NAN;
        }
        if value < d.min {
            return 0.0;
        }
        if value > d.max {
            return 1.0;
        }
        if cs.len() == 1 {
            return 0.5;
        }

        let i = cs.partition_point(|c| c.mean < value);
        let rank = if i == 0 && value < cs[0].mean {
            let c = cs[0];
            lerp(
                0.5,
                c.weight as f64 / 2.0,
                (value - d.min) / (c.mean - d.min),
            )
        } else if i >= cs.len() - 1 && value >= cs[cs.len() - 1].mean {
            // Kvrocks assigns the full weight when the single last centroid is reached.
            total
        } else if cs[i].mean == value {
            let j = i + cs[i..].partition_point(|c| c.mean == value);
            (self.before(i) + self.before(j)) as f64 / 2.0
        } else {
            let left = cs[i - 1];
            let right = cs[i];
            let before = self.before(i - 1) as f64;
            if left.weight == 1 && right.weight == 1 {
                before + 1.0
            } else {
                let left_excluded = if left.weight == 1 { 0.5 } else { 0.0 };
                let right_excluded = if right.weight == 1 { 0.5 } else { 0.0 };
                let base = before + left.weight as f64 / 2.0 + left_excluded;
                let width =
                    (left.weight + right.weight) as f64 / 2.0 - left_excluded - right_excluded;
                lerp(
                    base,
                    base + width,
                    (value - left.mean) / (right.mean - left.mean),
                )
            }
        };
        (rank / total).clamp(0.0, 1.0)
    }

    fn rank(&self, value: f64, reverse: bool) -> i64 {
        if self.weight == 0 {
            return -2;
        }
        if (!reverse && value < self.digest.min) || (reverse && value > self.digest.max) {
            return -1;
        }
        let cs = &self.digest.centroids;
        if value.is_nan() {
            return if reverse { self.weight } else { 0 };
        }
        if value.is_infinite() {
            let same = |first: Centroid, next: Centroid| compare(first.mean, next.mean).is_eq();
            let weight = if reverse {
                let first = *cs.last().unwrap();
                cs.iter()
                    .rev()
                    .take_while(|&&c| same(first, c))
                    .map(|c| c.weight)
                    .sum::<i64>()
            } else {
                let first = cs[0];
                cs.iter()
                    .take_while(|&&c| same(first, c))
                    .map(|c| c.weight)
                    .sum::<i64>()
            };
            return weight / 2;
        }
        let lower = cs.partition_point(|c| compare(c.mean, value) == Ordering::Less);
        let upper =
            lower + cs[lower..].partition_point(|c| compare(c.mean, value) == Ordering::Equal);
        let low_weight = self.before(lower);
        let high_weight = self.before(upper);
        let center = low_weight + (high_weight - low_weight) / 2;
        if reverse {
            self.weight - high_weight + (high_weight - low_weight) / 2
        } else {
            center
        }
    }

    fn by_rank(&self, rank: i64, reverse: bool) -> f64 {
        if self.weight == 0 {
            return f64::NAN;
        }
        if rank >= self.weight {
            return if reverse {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
        }
        let index = if reverse {
            self.weight - 1 - rank
        } else {
            rank
        };
        self.digest.centroids[self.ends.partition_point(|&end| end <= index)].mean
    }

    fn trimmed_mean(&self, low: f64, high: f64) -> f64 {
        let left = (self.weight as f64 * low).floor() as i64;
        let right = (self.weight as f64 * high).ceil() as i64;
        let mut sum = 0.0;
        let mut count = 0;
        for (i, c) in self.digest.centroids.iter().enumerate() {
            let before = self.before(i);
            let kept = (c.weight - (left - before).clamp(0, c.weight)).min((right - before).max(0));
            sum += c.mean * kept as f64;
            count += kept;
            if self.ends[i] >= right {
                break;
            }
        }
        sum / count as f64
    }
}

fn compare(a: f64, b: f64) -> Ordering {
    if a == b
        || a.is_finite()
            && b.is_finite()
            && (a - b).abs() <= 1e-9_f64.max(a.abs().max(b.abs()) * 1e-12)
    {
        Ordering::Equal
    } else {
        a.total_cmp(&b)
    }
}

fn invalid(reason: &str) -> Reply {
    Reply::error(format!("ERR Invalid argument: {reason}"))
}

fn limit() -> Reply {
    Reply::error("ERR Kvslate TDIGEST work limit exceeded")
}

fn general(value: f64) -> String {
    if value.is_nan() {
        "nan".to_owned()
    } else if value.is_infinite() {
        value.to_string()
    } else {
        general_float(value)
    }
}

fn shortest(value: f64) -> String {
    if value.is_nan() {
        return "nan".to_owned();
    }
    if value.is_infinite() {
        return value.to_string();
    }
    let scientific = format!("{value:e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("finite scientific notation");
    let exponent: i32 = exponent.parse().expect("decimal exponent");
    if (-4..16).contains(&exponent) {
        value.to_string()
    } else {
        format!("{mantissa}e{exponent:+03}")
    }
}

fn query(digest: &Digest, query: Query) -> Result<Reply, Reply> {
    let d = Distribution::new(digest);
    Ok(match query {
        Query::TrimmedMean(low, high) => Reply::bulk(general(d.trimmed_mean(low, high))),
        Query::Quantile(qs) => Reply::Array(
            qs.into_iter()
                .map(|q| d.quantile(q).map(|answer| Reply::bulk(general(answer))))
                .collect::<Result<_, _>>()?,
        ),
        Query::Cdf(values) => Reply::Array(
            values
                .into_iter()
                .map(|value| Reply::Double(general(d.cdf(value))))
                .collect(),
        ),
        Query::Rank(values, reverse) => {
            let mut unique = BTreeMap::new();
            for (raw, value) in &values {
                unique.insert(raw, *value);
            }
            let mut unique: Vec<_> = unique.into_values().collect();
            unique.sort_by(f64::total_cmp);
            if d.weight > 0
                && unique
                    .windows(2)
                    .any(|pair| compare(pair[0], pair[1]) == Ordering::Equal)
            {
                return Err(invalid("invalid result when computing rank or revrank"));
            }
            Reply::Array(
                values
                    .into_iter()
                    .map(|(_, value)| Reply::Integer(d.rank(value, reverse)))
                    .collect(),
            )
        }
        Query::ByRank(ranks, reverse) => {
            let mut unique = BTreeMap::new();
            for (raw, rank) in &ranks {
                unique.insert(raw, *rank);
            }
            let mut unique: Vec<_> = unique.into_values().collect();
            unique.sort_unstable();
            if d.weight > 0 && unique.windows(2).any(|pair| pair[0] == pair[1]) {
                return Err(invalid("invalid result when getting byrank or byrevrank"));
            }
            Reply::Array(
                ranks
                    .into_iter()
                    .map(|(_, rank)| Reply::Double(shortest(d.by_rank(rank, reverse))))
                    .collect(),
            )
        }
    })
}

pub(crate) fn validate_portable(data: &[u8]) -> Result<(), StorageError> {
    Digest::decode(data).map(|_| ())
}

fn payload(root: &Root) -> Result<Option<Digest>, StorageError> {
    match &root.value {
        Value::TDigest(data) => Digest::decode(data).map(Some),
        _ => Ok(None),
    }
}

fn with_digest(previous: Option<&Root>, digest: &Digest) -> Root {
    Root {
        deadline: previous.and_then(|root| root.deadline),
        value: Value::TDigest(digest.encode()),
    }
}

fn fits(work: &WorkBudget, nodes: usize, mutations: usize, keys_bytes: usize) -> bool {
    nodes <= MAX_NODES
        && nodes <= work.rows as usize
        && mutations <= work.mutations as usize
        && nodes * 64 + keys_bytes <= work.temporary_bytes
}

pub(crate) async fn evaluate(
    txn: &Txn,
    _scope: Scope,
    key: &[u8],
    command: TDigestCommand,
    now: i64,
    work: &WorkBudget,
) -> Result<Effects, StorageError> {
    use TDigestCommand::*;
    let previous = txn.get_root(key).await?;
    let live = previous.as_ref().filter(|root| root.is_live(now));
    let digest = if let Some(root) = live {
        let Some(digest) = payload(root)? else {
            return Ok(Reply::error(WRONG_TYPE).into());
        };
        Some(digest)
    } else {
        None
    };
    if let Create(compression) = command {
        if digest.is_some() {
            return Ok(Reply::error("ERR key already exists").into());
        }
        txn.replace_root(
            key,
            previous.as_ref(),
            Some(&with_digest(None, &Digest::new(compression))),
        )?;
        return Ok(Reply::Simple("OK").into());
    }
    if let Merge {
        sources,
        compression,
        overwrite,
    } = command
    {
        let destination = Destination {
            key,
            previous,
            digest,
        };
        return merge(txn, destination, sources, compression, overwrite, now, work)
            .await
            .map(Effects::from);
    }
    let Some(mut digest) = digest else {
        return Ok(Reply::error("ERR key does not exist").into());
    };
    let reply = match command {
        Add(values) => {
            if !fits(work, digest.nodes() + values.len(), 1, key.len())
                || digest.weight() + values.len() as i64 > MAX_WEIGHT
            {
                return Ok(limit().into());
            }
            digest.add(values);
            txn.replace_root(key, live, Some(&with_digest(live, &digest)))?;
            Reply::Simple("OK")
        }
        Reset => {
            txn.replace_root(
                key,
                live,
                Some(&with_digest(live, &Digest::new(digest.compression))),
            )?;
            Reply::Simple("OK")
        }
        Info => digest.info(),
        Extreme(min) => Reply::bulk(if digest.observations == 0 {
            "nan".to_owned()
        } else {
            shortest(if min { digest.min } else { digest.max })
        }),
        Query(input) => {
            if !fits(work, digest.nodes(), 1, key.len()) {
                return Ok(limit().into());
            }
            let rewritten = digest.compress();
            let reply = query(&digest, input).unwrap_or_else(|error| error);
            if reply.encoded_upper_bound() > work.reply_bytes {
                return Ok(reply_limit().into());
            }
            if rewritten {
                txn.rewrite_root(key, &with_digest(live, &digest))?;
            }
            reply
        }
        Create(_) | Merge { .. } => unreachable!(),
    };
    Ok(reply.into())
}

struct Destination<'a> {
    key: &'a [u8],
    previous: Option<Root>,
    digest: Option<Digest>,
}

async fn merge(
    txn: &Txn,
    dest: Destination<'_>,
    sources: Vec<Bytes>,
    compression: Option<u16>,
    overwrite: bool,
    now: i64,
    work: &WorkBudget,
) -> Result<Reply, StorageError> {
    let Destination {
        key,
        previous,
        digest: mut dest,
    } = dest;
    let mut cached = HashMap::<Bytes, (Root, Digest, bool)>::new();
    let keys_bytes = key.len() + sources.iter().map(Bytes::len).sum::<usize>();
    if !fits(work, sources.len(), sources.len() + 1, keys_bytes) {
        return Ok(limit());
    }
    let mut nodes = sources.len();
    let mut total = 0;
    let mut selected = 0;
    let mut result = Digest::new(1);
    let mut inputs = Vec::new();
    for source in sources {
        let unique = !cached.contains_key(&source);
        if unique {
            let Some(root) = txn.load_live(&source, now).await? else {
                let reason = String::from_utf8_lossy(&source);
                let reason = reason.replace(['\r', '\n'], "?");
                return Ok(invalid(&format!("key does not exist: {reason}")));
            };
            let Some(digest) = payload(&root)? else {
                return Ok(Reply::error(WRONG_TYPE));
            };
            if !fits(work, nodes + digest.nodes(), cached.len() + 1, keys_bytes) {
                return Ok(limit());
            }
            cached.insert(source.clone(), (root, digest, false));
        }
        let mutations = cached.len() + 1;
        let (_, digest, rewritten) = cached.get_mut(&source).unwrap();
        nodes += digest.nodes();
        total += digest.weight();
        if total > MAX_WEIGHT || !fits(work, nodes, mutations, keys_bytes) {
            return Ok(limit());
        }
        *rewritten |= digest.compress();
        selected = selected.max(digest.compression);
        if unique {
            result.observations += digest.observations;
        }
        result.min = result.min.min(digest.min);
        result.max = result.max.max(digest.max);
        if !digest.centroids.is_empty() {
            inputs.push((digest.compression, digest.centroids.clone()));
        }
    }
    if let Some(existing) = dest.as_mut().filter(|_| !overwrite) {
        nodes += existing.nodes();
        total += existing.weight();
        if total > MAX_WEIGHT || !fits(work, nodes, cached.len() + 1, keys_bytes) {
            return Ok(limit());
        }
        existing.compress();
        selected = existing.compression;
        result.observations += existing.observations;
        result.min = result.min.min(existing.min);
        result.max = result.max.max(existing.max);
        if !existing.centroids.is_empty() {
            inputs.push((
                existing.compression,
                std::mem::take(&mut existing.centroids),
            ));
        }
    }
    result.compression = compression.unwrap_or(selected);
    result.centroids = match inputs.as_slice() {
        [(compression, only)] if *compression == result.compression => only.clone(),
        _ => compress(
            inputs.into_iter().flat_map(|(_, c)| c).collect(),
            result.compression,
        ),
    };
    for (source, (root, digest, rewritten)) in cached {
        if rewritten && source.as_ref() != key {
            txn.rewrite_root(&source, &with_digest(Some(&root), &digest))?;
        }
    }
    let deadline = previous.as_ref().filter(|root| root.is_live(now));
    txn.replace_root(
        key,
        previous.as_ref(),
        Some(&with_digest(deadline, &result)),
    )?;
    Ok(Reply::Simple("OK"))
}
