use redis::Cmd;
use serde_json::Value;
use sha2::Sha256;

use super::value_hooks::{MigrationValue, add};
use super::{Ack, Connection, Data, Extraction, Kind, MAX_FRAME, Result, bulk_size};

pub(super) struct JsonValue;

impl MigrationValue for JsonValue {
    type Payload = [u8];
    const KIND: Kind = Kind::Json;

    fn migration_read(conn: &mut Connection, key: &[u8]) -> Result<Extraction> {
        let Some(mut raw): Option<Vec<u8>> = redis::cmd("JSON.GET").arg(key).query(conn)? else {
            return Ok(Extraction::Missing);
        };
        if raw.len() > MAX_FRAME {
            return Ok(Extraction::Oversize);
        }
        if !integers_fit(&mut raw) {
            return Ok(Extraction::Unsupported(
                "JSON integer is outside the destination's 64-bit range",
            ));
        }
        let Ok(value) = serde_json::from_slice::<Value>(&raw) else {
            return Ok(Extraction::Unsupported(
                "JSON cannot be parsed within the destination's number and nesting limits",
            ));
        };
        let mut nodes = 4096;
        if !fits(&value, 0, &mut nodes) {
            return Ok(Extraction::Oversize);
        }
        Ok(Extraction::Present(Data::Json(serde_json::to_vec(&value)?)))
    }

    fn migration_verify(value: &[u8], digest: &mut Sha256) {
        add(digest, value);
    }
}

impl JsonValue {
    pub(super) fn write(key: &[u8], value: &[u8]) -> (Cmd, Ack, usize, usize) {
        let mut command = redis::cmd("JSON.SET");
        command.arg(key).arg("$").arg(value);
        let body = bulk_size(8) + bulk_size(key.len()) + bulk_size(1) + bulk_size(value.len());
        (command, Ack::Ok, 4, body)
    }
}

fn fits(value: &Value, depth: usize, nodes: &mut usize) -> bool {
    if depth > 64 || *nodes == 0 {
        return false;
    }
    *nodes -= 1;
    match value {
        Value::Array(items) => items.iter().all(|item| fits(item, depth + 1, nodes)),
        Value::Object(fields) => fields.values().all(|item| fits(item, depth + 1, nodes)),
        _ => true,
    }
}

// Inspect whole integer tokens before serde can round them to binary64. The
// destination interprets an integer -0 as zero and distinguishes it from -0.0.
fn integers_fit(raw: &mut [u8]) -> bool {
    let mut i = 0;
    while let Some(&byte) = raw.get(i) {
        if byte == b'"' {
            i += 1;
            while let Some(&byte) = raw.get(i) {
                i += 1;
                match byte {
                    b'"' => break,
                    b'\\' if i < raw.len() => i += 1,
                    _ => {}
                }
            }
        } else if byte == b'-' || byte.is_ascii_digit() {
            let start = i;
            i += 1;
            while raw.get(i).is_some_and(|byte| {
                byte.is_ascii_digit() || matches!(byte, b'.' | b'e' | b'E' | b'-' | b'+')
            }) {
                i += 1;
            }
            let token = &raw[start..i];
            if token == b"-0" {
                raw[start] = b' ';
            } else if token.len() >= 19 && token[1..].iter().all(u8::is_ascii_digit) {
                let token = std::str::from_utf8(token).expect("ASCII integer token");
                if byte == b'-' && token.parse::<i64>().is_err()
                    || byte != b'-' && token.parse::<u64>().is_err()
                {
                    return false;
                }
            }
        } else {
            i += 1;
        }
    }
    true
}
