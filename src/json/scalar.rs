use serde_json::{Number, Value};

use crate::command::json::Scalar;
use crate::resp::Reply;

use super::{Format, JsonResult, NULL, Path, Work, Writer, at_mut, invalid, locations, parse};

pub(super) fn operand(command: &Scalar) -> JsonResult<Option<f64>> {
    let (Scalar::Increment(arg) | Scalar::Multiply(arg)) = command else {
        return Ok(None);
    };
    match parse(arg) {
        Ok(Value::Number(number)) => Ok(number.as_f64()),
        Err(error) if error == super::limit() => Err(error),
        _ => Err(invalid("the input value should be a number")),
    }
}

pub(super) fn apply(
    document: &mut Option<Value>,
    path: &[u8],
    command: Scalar,
    operand: Option<f64>,
    work: &mut Work,
) -> JsonResult<(Reply, bool)> {
    let Some(document) = document else {
        let reply = match command {
            Scalar::StrLen { explicit: true } => missing_key(),
            Scalar::StrLen { explicit: false } | Scalar::Toggle => NULL,
            _ => not_found(),
        };
        return Ok((reply, false));
    };
    let path = Path::parse(path)?;
    if let Scalar::StrLen { .. } = command {
        let replies = path
            .select(document, work)?
            .into_iter()
            .map(|(_, value)| {
                value
                    .as_str()
                    .map_or(NULL, |s| Reply::Integer(s.len() as i64))
            })
            .collect();
        return Ok((Reply::Array(replies), false));
    }
    let suffix = if let Scalar::StrAppend(arg) = &command {
        match parse(arg)? {
            Value::String(suffix) => Some(suffix),
            _ => return Err(invalid("STRAPPEND need input a string to append")),
        }
    } else {
        None
    };
    let reverse = operand.is_some();
    let selected = locations(document, &path, reverse, work)?;
    let mut changed = false;
    let mut replies = Vec::with_capacity(selected.len());
    let mut numbers = Vec::new();
    for location in selected {
        let value = at_mut(document, &location).expect("scalar updates preserve locations");
        match &command {
            Scalar::Increment(_) | Scalar::Multiply(_) => {
                let output = if let Some(number) = value.as_f64() {
                    let operand = operand.unwrap();
                    let result = if matches!(command, Scalar::Increment(_)) {
                        number + operand
                    } else {
                        number * operand
                    };
                    let result = if result.fract() == 0.0
                        && result >= i64::MIN as f64
                        && result < -(i64::MIN as f64)
                    {
                        Number::from(result as i64)
                    } else {
                        Number::from_f64(result)
                            .ok_or_else(|| invalid("the result is an infinite number"))?
                    };
                    changed = true;
                    *value = Value::Number(result.clone());
                    Value::Number(result)
                } else {
                    Value::Null
                };
                numbers.push(output);
            }
            Scalar::StrAppend(_) => {
                let reply = if let Value::String(value) = value {
                    let suffix = suffix.as_ref().unwrap();
                    work.allocate(suffix.len())?;
                    value.push_str(suffix);
                    changed = true;
                    Reply::Integer(value.len() as i64)
                } else {
                    NULL
                };
                replies.push(reply);
            }
            Scalar::Toggle => {
                let reply = if let Value::Bool(value) = value {
                    *value = !*value;
                    changed = true;
                    Reply::Integer(i64::from(*value))
                } else {
                    NULL
                };
                replies.push(reply);
            }
            Scalar::StrLen { .. } => unreachable!(),
        }
    }
    let reply = if reverse {
        let mut writer = Writer::new(Format::default(), work.reply.saturating_sub(16));
        writer.array(&numbers, 0)?;
        Reply::bulk(writer.finish())
    } else {
        Reply::Array(replies)
    };
    work.reply(reply.encoded_upper_bound())?;
    Ok((reply, changed))
}

pub(super) fn not_found() -> Reply {
    Reply::error("ERR NotFound: ")
}

pub(super) fn missing_key() -> Reply {
    Reply::error("ERR could not perform this operation on a key that doesn't exist")
}
