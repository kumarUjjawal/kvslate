use serde_json::Value;

use crate::command::json::Object;
use crate::resp::Reply;

use super::{JsonResult, NULL, Path, Work, at_mut, edit_locations};

pub(super) fn apply(
    document: &mut Option<Value>,
    path: &[u8],
    command: Object,
    work: &mut Work,
) -> JsonResult<(Reply, bool)> {
    let Some(document) = document else {
        let reply = match command {
            Object::Len { explicit: true } => {
                let path = String::from_utf8_lossy(path);
                let path = path.replace(['\r', '\n'], "?");
                Reply::error(format!("ERR Path '{path}' does not exist or not an object"))
            }
            _ => NULL,
        };
        return Ok((reply, false));
    };
    let path = Path::parse(path)?;
    if matches!(command, Object::Clear) {
        let mut cleared = 0;
        for location in edit_locations(document, &path, work)? {
            if let Some(value) = at_mut(document, &location) {
                cleared += i64::from(clear(value));
            }
        }
        return Ok((Reply::Integer(cleared), cleared != 0));
    }
    let mut replies = Vec::new();
    work.reply(16)?;
    for (_, value) in path.select(document, work)? {
        let response = match (value, &command) {
            (Value::Object(fields), Object::Keys) => {
                work.reply(16)?;
                let mut keys = Vec::with_capacity(fields.len());
                for key in fields.keys() {
                    work.reply(16 + key.len())?;
                    keys.push(Reply::bulk(key.clone()));
                }
                replies.push(Reply::Array(keys));
                continue;
            }
            (Value::Object(fields), Object::Len { .. }) => Reply::Integer(fields.len() as i64),
            _ => NULL,
        };
        work.reply(response.encoded_upper_bound())?;
        replies.push(response);
    }
    Ok((Reply::Array(replies), false))
}

fn clear(value: &mut Value) -> bool {
    match value {
        Value::Object(fields) if !fields.is_empty() => fields.clear(),
        Value::Array(items) if !items.is_empty() => items.clear(),
        Value::Number(number) if number.as_f64() != Some(0.0) => *number = 0.into(),
        _ => return false,
    }
    true
}
