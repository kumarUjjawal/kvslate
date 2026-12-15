use serde_json::Value;

use crate::command::json::Array;
use crate::resp::Reply;

use super::scalar::{missing_key, not_found};
use super::{
    Format, JsonResult, NULL, Path, Work, Writer, at_mut, compare_scalars, edit_locations, parse,
};

pub(super) fn apply(
    document: &mut Option<Value>,
    path: &[u8],
    command: Array,
    work: &mut Work,
) -> JsonResult<(Reply, bool)> {
    let values = match &command {
        Array::Append(args) | Array::Insert(_, args) => {
            let mut values = Vec::with_capacity(args.len());
            let mut bytes = 0;
            let mut nodes = 0;
            for arg in args {
                let value = parse(arg)?;
                let size = super::text::nodes(&value);
                nodes += size;
                if nodes > super::MAX_NODES {
                    return Err(super::limit());
                }
                values.push(value);
                bytes += arg.len();
            }
            Some((values, bytes, nodes))
        }
        _ => None,
    };
    let Some(document) = document else {
        let reply = match command {
            Array::Append(_) | Array::Pop(_) => not_found(),
            Array::Trim(..) => missing_key(),
            _ => NULL,
        };
        return Ok((reply, false));
    };
    let path = Path::parse(path)?;
    match command {
        Array::Len | Array::Index(..) => {
            let query = match command {
                Array::Index(needle, start, end) => Some((parse(&needle)?, start, end)),
                _ => None,
            };
            let mut replies = Vec::new();
            for (_, value) in path.select(document, work)? {
                let reply = match (value.as_array(), &query) {
                    (Some(array), Some((needle, start, end))) => {
                        Reply::Integer(find(array, needle, *start, *end, work)?)
                    }
                    (Some(array), None) => Reply::Integer(array.len() as i64),
                    _ => NULL,
                };
                replies.push(reply);
            }
            let reply = Reply::Array(replies);
            work.reply(reply.encoded_upper_bound())?;
            Ok((reply, false))
        }
        _ => {
            let mut changed = false;
            let mut replies = Vec::new();
            work.reply(16)?;
            for location in edit_locations(document, &path, work)? {
                // Ancestors are updated after descendants so edits cannot invalidate a later location.
                let (reply, written) =
                    if let Some(Value::Array(array)) = at_mut(document, &location) {
                        update(array, &command, values.as_ref(), work)?
                    } else {
                        (NULL, false)
                    };
                work.reply(reply.encoded_upper_bound())?;
                changed |= written;
                replies.push(reply);
            }
            Ok((Reply::Array(replies), changed))
        }
    }
}

fn update(
    array: &mut Vec<Value>,
    command: &Array,
    values: Option<&(Vec<Value>, usize, usize)>,
    work: &mut Work,
) -> JsonResult<(Reply, bool)> {
    let len = array.len() as i64;
    match command {
        Array::Append(_) | Array::Insert(..) => {
            let i = match command {
                Array::Insert(index, _) => offset(*index, len),
                _ => len,
            };
            if !(0..=len).contains(&i) {
                return Ok((NULL, false));
            }
            let (values, bytes, nodes) = values.unwrap();
            work.allocate(*bytes)?;
            work.mutate(*nodes)?;
            array.splice(i as usize..i as usize, values.iter().cloned());
            Ok((Reply::Integer(array.len() as i64), true))
        }
        Array::Pop(index) => {
            if array.is_empty() {
                return Ok((NULL, false));
            }
            let index = offset(*index, len).clamp(0, len - 1) as usize;
            let popped = array.remove(index);
            let mut writer = Writer::new(Format::default(), work.reply.saturating_sub(16));
            writer.value(&popped, 0)?;
            Ok((Reply::bulk(writer.finish()), true))
        }
        Array::Trim(start, stop) => {
            if array.is_empty() {
                return Ok((Reply::Integer(0), false));
            }
            let start = offset(*start, len).clamp(0, len) as usize;
            let end = offset(*stop, len).clamp(0, len - 1) as usize + 1;
            if start >= end {
                array.clear();
            } else {
                array.truncate(end);
                array.drain(..start);
            }
            Ok((
                Reply::Integer(array.len() as i64),
                array.len() as i64 != len,
            ))
        }
        _ => unreachable!(),
    }
}

fn offset(index: i64, len: i64) -> i64 {
    if index < 0 { len + index } else { index }
}

fn find(
    array: &[Value],
    needle: &Value,
    start: i64,
    stop: i64,
    work: &mut Work,
) -> JsonResult<i64> {
    if array.is_empty() {
        return Ok(-1);
    }
    let len = array.len() as i64;
    let start = offset(start, len).clamp(0, len - 1);
    let end = if stop == 0 {
        len
    } else {
        offset(stop, len).clamp(0, len)
    };
    for index in start..end {
        if equal(&array[index as usize], needle, work)? {
            return Ok(index);
        }
    }
    Ok(-1)
}

fn equal(left: &Value, right: &Value, work: &mut Work) -> JsonResult<bool> {
    work.visit()?;
    match (left, right) {
        (Value::Object(left), Value::Object(right)) if left.len() == right.len() => {
            for ((left_key, left), (right_key, right)) in left.iter().zip(right) {
                work.allocate(left_key.len().min(right_key.len()))?;
                if left_key != right_key || !equal(left, right, work)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        (Value::Array(left), Value::Array(right)) if left.len() == right.len() => {
            for (left, right) in left.iter().zip(right) {
                if !equal(left, right, work)? {
                    return Ok(false);
                }
            }
            Ok(true)
        }
        _ => Ok(compare_scalars(left, right, work)?.is_some_and(|ord| ord.is_eq())),
    }
}
