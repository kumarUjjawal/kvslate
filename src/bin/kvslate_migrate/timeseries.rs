use std::collections::BTreeMap;

use redis::{Cmd, Value};
use sha2::{Digest, Sha256};

use super::value_hooks::{MigrationValue, add, info_field, info_map};
use super::{Ack, COLLECTION_ITEMS, Connection, Data, Extraction, Kind, Result, bulk_size};

pub(super) struct TimeSeriesValue {
    retention: u64,
    chunk: u64,
    encoding: String,
    policy: String,
    labels: BTreeMap<Vec<u8>, Vec<u8>>,
    samples: Vec<(u64, u64)>,
}

impl TimeSeriesValue {
    pub(super) fn len(&self) -> usize {
        self.samples.len()
    }

    pub(super) fn writes(
        &self,
        key: &[u8],
        emit: &mut impl FnMut(Cmd, Ack, usize, usize) -> Result<bool>,
    ) -> Result<bool> {
        let key_size = bulk_size(key.len());
        let mut create = redis::cmd("TS.CREATE");
        let retention = self.retention.to_string();
        let chunk = self.chunk.to_string();
        let settings = [
            "RETENTION",
            &retention,
            "CHUNK_SIZE",
            &chunk,
            "ENCODING",
            &self.encoding,
            "DUPLICATE_POLICY",
            &self.policy,
            "LABELS",
        ];
        create.arg(key).arg(&settings);
        let mut bytes =
            bulk_size(9) + key_size + settings.iter().map(|s| bulk_size(s.len())).sum::<usize>();
        for (name, value) in &self.labels {
            create.arg(name).arg(value);
            bytes += bulk_size(name.len()) + bulk_size(value.len());
        }
        if !emit(
            create,
            Ack::Ok,
            2 + settings.len() + self.labels.len() * 2,
            bytes,
        )? {
            return Ok(false);
        }
        for &(timestamp, bits) in &self.samples {
            let time = timestamp.to_string();
            let value = format!("{:e}", f64::from_bits(bits));
            let mut command = redis::cmd("TS.ADD");
            command.arg(key).arg(&time).arg(&value);
            let bytes = bulk_size(6) + key_size + bulk_size(time.len()) + bulk_size(value.len());
            if !emit(command, Ack::Integer(timestamp as i64), 4, bytes)? {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

impl MigrationValue for TimeSeriesValue {
    type Payload = Self;
    const KIND: Kind = Kind::TimeSeries;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let info = info_map(redis::cmd("TS.INFO").arg(key).query(conn)?)?;
        if info_field::<Option<Vec<u8>>>(&info, "sourceKey")?.is_some()
            || !info_field::<Vec<Value>>(&info, "rules")?.is_empty()
        {
            return Ok(Extraction::Unsupported(
                "time series has compaction links without exact state export and restore",
            ));
        }

        let retention = u64::try_from(info_field::<i64>(&info, "retentionTime")?)?;
        let first = u64::try_from(info_field::<i64>(&info, "firstTimestamp")?)?;
        let last = u64::try_from(info_field::<i64>(&info, "lastTimestamp")?)?;
        if retention > 0 && last > retention {
            return Ok(Extraction::Unsupported(
                "time series retention can hide samples that a later TS.ALTER can reveal",
            ));
        }
        let chunk = u64::try_from(info_field::<i64>(&info, "chunkSize")?)?;
        let encoding: String = info_field(&info, "chunkType")?;
        let policy: String = info_field(&info, "duplicatePolicy")?;
        if chunk == 0
            || !matches!(encoding.as_str(), "compressed" | "uncompressed")
            || !matches!(
                policy.as_str(),
                "block" | "first" | "last" | "min" | "max" | "sum"
            )
        {
            return Ok(Extraction::Unsupported(
                "time series settings are outside the destination contract",
            ));
        }
        let raw_labels: Vec<(Vec<u8>, Option<Vec<u8>>)> = info_field(&info, "labels")?;
        let mut labels = BTreeMap::new();
        let mut label_bytes = 0;
        if raw_labels.len() > 64 {
            return Ok(Extraction::Oversize);
        }
        for (name, value) in raw_labels {
            let value = value.unwrap_or_default();
            label_bytes += name.len() + value.len();
            if label_bytes > 32 * 1024 {
                return Ok(Extraction::Oversize);
            }
            if labels.insert(name, value).is_some() {
                return Err("duplicate time series label".into());
            }
        }

        let mut samples = Vec::new();
        let mut start = 0;
        loop {
            let page: Vec<(i64, f64)> = redis::cmd("TS.RANGE")
                .arg(key)
                .arg(start)
                .arg("+")
                .arg("COUNT")
                .arg(128)
                .query(conn)?;
            if page.is_empty() {
                break;
            }
            for (timestamp, value) in page {
                let timestamp = u64::try_from(timestamp)?;
                if !value.is_finite() {
                    return Ok(Extraction::Unsupported(
                        "time series contains a nonfinite sample",
                    ));
                }
                if timestamp < start || timestamp > last {
                    return Err("TS.RANGE timestamps differ from live TS.INFO".into());
                }
                if samples.len() == COLLECTION_ITEMS {
                    return Ok(Extraction::Oversize);
                }
                samples.push((timestamp, value.to_bits()));
                start = timestamp + 1;
            }
            if start > last {
                break;
            }
        }
        if samples.first().map_or(0, |sample| sample.0) != first
            || samples.last().map_or(0, |sample| sample.0) != last
        {
            return Err("TS.RANGE boundaries differ from live TS.INFO".into());
        }
        Ok(Extraction::Present(Data::TimeSeries(Self {
            retention,
            chunk,
            encoding,
            policy,
            labels,
            samples,
        })))
    }

    fn migration_verify(series: &Self, digest: &mut Sha256) {
        digest.update(series.retention.to_be_bytes());
        digest.update(series.chunk.to_be_bytes());
        add(digest, series.encoding.as_bytes());
        add(digest, series.policy.as_bytes());
        digest.update((series.labels.len() as u64).to_be_bytes());
        for (key, value) in &series.labels {
            add(digest, key);
            add(digest, value);
        }
        digest.update((series.samples.len() as u64).to_be_bytes());
        for (timestamp, bits) in &series.samples {
            digest.update(timestamp.to_be_bytes());
            digest.update(bits.to_be_bytes());
        }
    }
}
