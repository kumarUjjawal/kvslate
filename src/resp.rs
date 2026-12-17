use bytes::{Bytes, BytesMut};
use std::ops::Range;

pub(crate) const MAX_FRAME: usize = 1024 * 1024;
pub(crate) const MAX_ARGS: usize = 1024;
pub(crate) const MAX_REPLY: usize = 2 * MAX_FRAME;
pub(crate) const MAX_COLLECTION_REPLY: usize = 16 * MAX_FRAME;

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(crate) enum Protocol {
    #[default]
    Resp2,
    Resp3,
}

#[derive(Debug, PartialEq)]
pub(crate) enum Reply {
    Simple(&'static str),
    ScriptStatus(Bytes),
    Boolean(bool),
    BigNumber(Bytes),
    Verbatim([u8; 3], Bytes),
    Error(String),
    Integer(i64),
    Bulk(Option<Bytes>),
    Text(Bytes),
    Array(Vec<Reply>),
    Push(Vec<Reply>),
    Silent,
    NullArray,
    Set(Vec<Reply>),
    Score(f64),
    Double(String),
    RawDouble(String),
    RawNull,
    ScoredArray(Vec<(Reply, f64)>),
    Map(Vec<(Reply, Reply)>),
    EncodedCollection(Bytes),
}

impl Reply {
    pub(crate) fn error(message: impl Into<String>) -> Self {
        Self::Error(message.into())
    }

    pub(crate) fn bulk(value: impl Into<Bytes>) -> Self {
        Self::Bulk(Some(value.into()))
    }

    pub(crate) fn encoded_upper_bound(&self) -> usize {
        match self {
            Self::Silent => 0,
            Self::Simple(s) => 3 + s.len(),
            Self::ScriptStatus(s) => 3 + s.len(),
            Self::Boolean(_) => 4,
            Self::BigNumber(s) => 16 + s.len(),
            Self::Verbatim(_, s) => 20 + s.len(),
            Self::Error(s) => 3 + s.len(),
            Self::Integer(_) => 24,
            Self::Bulk(Some(bytes)) => 16 + bytes.len(),
            Self::Text(bytes) => 20 + bytes.len(),
            Self::Bulk(None) | Self::NullArray | Self::RawNull => 5,
            Self::Score(_) => 360,
            Self::Double(value) | Self::RawDouble(value) => 16 + value.len(),
            Self::ScoredArray(items) => {
                // A shortest binary64 score with a sign uses at most 32
                // bytes here. Allow another 16 for either protocol's framing.
                16 + items
                    .iter()
                    .map(|(m, _)| m.encoded_upper_bound() + 48)
                    .sum::<usize>()
            }
            Self::Array(items) | Self::Push(items) | Self::Set(items) => {
                16 + items.iter().map(Self::encoded_upper_bound).sum::<usize>()
            }
            Self::Map(items) => {
                16 + items
                    .iter()
                    .map(|(k, v)| k.encoded_upper_bound() + v.encoded_upper_bound())
                    .sum::<usize>()
            }
            Self::EncodedCollection(encoded) => encoded.len(),
        }
    }

    pub(crate) fn encode(&self, out: &mut Vec<u8>, protocol: Protocol) {
        fn line(out: &mut Vec<u8>, tag: u8, value: &[u8]) {
            out.push(tag);
            out.extend_from_slice(value);
            out.extend_from_slice(b"\r\n");
        }
        match self {
            Self::Simple(value) => line(out, b'+', value.as_bytes()),
            Self::ScriptStatus(value) => line(out, b'+', value),
            Self::Boolean(value) => match (protocol, value) {
                (Protocol::Resp3, true) => out.extend_from_slice(b"#t\r\n"),
                (Protocol::Resp3, false) => out.extend_from_slice(b"#f\r\n"),
                (Protocol::Resp2, true) => out.extend_from_slice(b":1\r\n"),
                (Protocol::Resp2, false) => out.extend_from_slice(b":0\r\n"),
            },
            Self::BigNumber(value) => match protocol {
                Protocol::Resp3 => line(out, b'(', value),
                Protocol::Resp2 => Self::bulk(value.clone()).encode(out, protocol),
            },
            Self::Verbatim(format, value) => match protocol {
                Protocol::Resp3 => {
                    line(out, b'=', (value.len() + 4).to_string().as_bytes());
                    out.extend_from_slice(format);
                    out.push(b':');
                    out.extend_from_slice(value);
                    out.extend_from_slice(b"\r\n");
                }
                Protocol::Resp2 => Self::bulk(value.clone()).encode(out, protocol),
            },
            Self::Error(value) => line(out, b'-', value.as_bytes()),
            Self::Integer(value) => line(out, b':', value.to_string().as_bytes()),
            Self::Map(entries) => {
                let (tag, count) = match protocol {
                    Protocol::Resp2 => (b'*', entries.len() * 2),
                    Protocol::Resp3 => (b'%', entries.len()),
                };
                line(out, tag, count.to_string().as_bytes());
                for (key, value) in entries {
                    key.encode(out, protocol);
                    value.encode(out, protocol);
                }
            }
            Self::Score(score) => double(out, protocol, &score_text(*score)),
            Self::Double(value) => double(out, protocol, value),
            // The reference TS commands use these frames in both protocol versions.
            Self::RawDouble(value) => line(out, b',', value.as_bytes()),
            Self::RawNull => out.extend_from_slice(b"_\r\n"),
            Self::ScoredArray(items) => {
                let flat = protocol == Protocol::Resp2;
                line(
                    out,
                    b'*',
                    (items.len() * if flat { 2 } else { 1 })
                        .to_string()
                        .as_bytes(),
                );
                for (member, score) in items {
                    if !flat {
                        out.extend_from_slice(b"*2\r\n");
                    }
                    member.encode(out, protocol);
                    Self::Score(*score).encode(out, protocol);
                }
            }
            Self::Set(items) => {
                let tag = if protocol == Protocol::Resp2 {
                    b'*'
                } else {
                    b'~'
                };
                line(out, tag, items.len().to_string().as_bytes());
                for item in items {
                    item.encode(out, protocol);
                }
            }
            Self::Silent => {}
            Self::EncodedCollection(encoded) => out.extend_from_slice(encoded),
            Self::Array(items) | Self::Push(items) => {
                let tag = if matches!(self, Self::Push(_)) && protocol == Protocol::Resp3 {
                    b'>'
                } else {
                    b'*'
                };
                line(out, tag, items.len().to_string().as_bytes());
                for item in items {
                    item.encode(out, protocol);
                }
            }
            Self::NullArray => out.extend_from_slice(match protocol {
                Protocol::Resp2 => b"*-1\r\n",
                Protocol::Resp3 => b"_\r\n",
            }),
            Self::Bulk(None) => out.extend_from_slice(match protocol {
                Protocol::Resp2 => b"$-1\r\n",
                Protocol::Resp3 => b"_\r\n",
            }),
            Self::Bulk(Some(value)) | Self::Text(value) => {
                let verbatim = matches!(self, Self::Text(_)) && protocol == Protocol::Resp3;
                let (tag, prefix) = if verbatim {
                    (b'=', b"txt:".as_slice())
                } else {
                    (b'$', b"".as_slice())
                };
                line(
                    out,
                    tag,
                    (prefix.len() + value.len()).to_string().as_bytes(),
                );
                out.extend_from_slice(prefix);
                out.extend_from_slice(value);
                out.extend_from_slice(b"\r\n");
            }
        }
    }
}

fn double(out: &mut Vec<u8>, protocol: Protocol, value: &str) {
    match protocol {
        Protocol::Resp3 => out.push(b','),
        Protocol::Resp2 => {
            out.push(b'$');
            out.extend_from_slice(value.len().to_string().as_bytes());
            out.extend_from_slice(b"\r\n");
        }
    }
    out.extend_from_slice(value.as_bytes());
    out.extend_from_slice(b"\r\n");
}

// Match the pinned Kvrocks general format: 17 significant digits with a
// fixed-point spelling for decimal exponents from -4 through 16.
pub(crate) fn general_float(value: f64) -> String {
    let scientific = format!("{value:.16e}");
    let (mantissa, exponent) = scientific
        .split_once('e')
        .expect("finite scientific notation");
    let exponent: i32 = exponent.parse().expect("decimal exponent");
    if (-4..17).contains(&exponent) {
        let decimals = (16 - exponent) as usize;
        let fixed = format!("{value:.decimals$}");
        if decimals == 0 {
            fixed
        } else {
            fixed.trim_end_matches('0').trim_end_matches('.').to_owned()
        }
    } else {
        let mantissa = mantissa.trim_end_matches('0').trim_end_matches('.');
        format!("{mantissa}e{exponent:+03}")
    }
}

pub(crate) fn score_text(score: f64) -> String {
    if !score.is_finite() || score == 0.0 {
        return score.to_string();
    }
    if score.fract() == 0.0 && score.abs() <= (i64::MAX / 2) as f64 {
        return (score as i64).to_string();
    }
    let scientific = format!("{score:e}");
    let (mantissa, exponent) = scientific.split_once('e').unwrap();
    let exponent = exponent.parse::<i32>().unwrap();
    let digits = mantissa.bytes().filter(u8::is_ascii_digit).count() as i32;
    let trailing = exponent - digits + 1;
    let plain = (0..8).contains(&trailing) || trailing < 0 && (trailing > -7 || exponent.abs() < 4);
    if plain {
        score.to_string()
    } else {
        format!("{mantissa}e{exponent:+}")
    }
}

#[derive(Default)]
pub(crate) struct Decoder {
    cursor: usize,
    count: usize,
    ranges: Vec<Range<usize>>,
    bulk_end: Option<usize>,
}

impl Decoder {
    pub(crate) fn decode(
        &mut self,
        buf: &mut BytesMut,
    ) -> Result<Option<(Vec<Bytes>, usize)>, &'static str> {
        if self.count == 0 {
            let Some((count, end)) = number(buf, 0, b'*')? else {
                return Ok(None);
            };
            if !(1..=MAX_ARGS).contains(&count) {
                return Err("invalid array length");
            }
            self.count = count;
            self.cursor = end;
        }
        while self.ranges.len() < self.count {
            if self.bulk_end.is_none() {
                let Some((len, start)) = number(buf, self.cursor, b'$')? else {
                    return Ok(None);
                };
                let end = start
                    .checked_add(len)
                    .filter(|end| *end <= MAX_FRAME - 2)
                    .ok_or("frame too large")?;
                self.cursor = start;
                self.bulk_end = Some(end);
            }
            let end = self.bulk_end.expect("bulk length parsed");
            if buf.len() < end + 2 {
                return Ok(None);
            }
            if &buf[end..end + 2] != b"\r\n" {
                return Err("invalid bulk terminator");
            }
            self.ranges.push(self.cursor..end);
            self.cursor = end + 2;
            self.bulk_end = None;
        }
        let size = self.cursor;
        let frame = buf.split_to(size).freeze();
        let args = self
            .ranges
            .drain(..)
            .map(|range| frame.slice(range))
            .collect();
        self.count = 0;
        self.cursor = 0;
        Ok(Some((args, size)))
    }
}

fn number(buf: &[u8], start: usize, tag: u8) -> Result<Option<(usize, usize)>, &'static str> {
    if start + 4 > MAX_FRAME {
        return Err("frame too large");
    }
    let Some((&first, rest)) = buf.get(start..).and_then(|slice| slice.split_first()) else {
        return Ok(None);
    };
    if first != tag {
        return Err("unexpected frame type");
    }
    let mut value = 0usize;
    for (i, &byte) in rest.iter().take(9).enumerate() {
        match byte {
            b'0'..=b'9' if i < 7 => value = value * 10 + usize::from(byte - b'0'),
            b'\r' if i > 0 => {
                return match rest.get(i + 1) {
                    Some(b'\n') => Ok(Some((value, start + i + 3))),
                    None => Ok(None),
                    _ => Err("invalid length terminator"),
                };
            }
            _ => return Err("invalid length"),
        }
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn byte_mutations_preserve_one_shot_and_fragmented_decoder_agreement() {
        let frame = b"*3\r\n$3\r\nSET\r\n$2\r\n\0k\r\n$3\r\n\r\n\xff\r\n";
        for index in 0..frame.len() {
            for byte in 0..=u8::MAX {
                let mut input = frame.to_vec();
                input[index] = byte;
                let complete = Decoder::default().decode(&mut BytesMut::from(input.as_slice()));
                let mut fragmented = Ok(None);
                let mut decoder = Decoder::default();
                let mut buffer = BytesMut::new();
                for chunk in input.chunks(3) {
                    buffer.extend_from_slice(chunk);
                    fragmented = decoder.decode(&mut buffer);
                    if !matches!(fragmented, Ok(None)) {
                        break;
                    }
                }
                assert_eq!(fragmented, complete, "mutation at {index} to {byte}");
            }
        }
    }
}
