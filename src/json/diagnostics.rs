use serde_json::Value;

use crate::command::json::Diagnostic;
use crate::resp::Reply;

use super::{Format, JsonResult, NULL, Path, Work, Writer, scalar::not_found, text};

pub(super) fn inspect(
    document: Option<&Value>,
    operation: Diagnostic,
    work: &mut Work,
) -> JsonResult<Reply> {
    let Some(document) = document else {
        return Ok(match operation {
            Diagnostic::Info => not_found(),
            Diagnostic::Resp(_) => NULL,
            Diagnostic::Memory(None) => Reply::Integer(0),
            Diagnostic::Memory(Some(_)) => Reply::Array(Vec::new()),
        });
    };
    match operation {
        Diagnostic::Info => Ok(Reply::Array(vec![
            Reply::bulk("storage_format"),
            Reply::bulk("json"),
        ])),
        Diagnostic::Resp(None) => resp(document, work),
        Diagnostic::Resp(Some(path)) => {
            work.reply(16)?;
            let mut replies = Vec::new();
            for (_, value) in Path::parse(&path)?.select(document, work)? {
                replies.push(resp(value, work)?);
            }
            Ok(Reply::Array(replies))
        }
        Diagnostic::Memory(path) => {
            let mut sizes = Vec::new();
            work.reply(16)?;
            for (_, value) in
                Path::parse(path.as_deref().unwrap_or(b"$"))?.select(document, work)?
            {
                let mut writer = Writer::new(Format::default(), work.bytes);
                writer.value(value, 0).map_err(|_| super::limit())?;
                let bytes = writer.finish().len();
                work.allocate(bytes)?;
                work.reply(24)?;
                sizes.push(Reply::Integer(bytes as i64));
            }
            Ok(Reply::Array(sizes))
        }
    }
}

fn resp(value: &Value, work: &mut Work) -> JsonResult<Reply> {
    work.visit()?;
    let scalar = match value {
        Value::Array(array) => {
            work.reply(20)?;
            let mut replies = vec![Reply::Simple("[")];
            for child in array {
                replies.push(resp(child, work)?);
            }
            return Ok(Reply::Array(replies));
        }
        Value::Object(fields) => {
            work.reply(20)?;
            let mut replies = vec![Reply::Simple("{")];
            for (key, value) in fields {
                work.reply(16 + key.len())?;
                replies.push(Reply::bulk(key.clone()));
                replies.push(resp(value, work)?);
            }
            return Ok(Reply::Array(replies));
        }
        Value::Bool(true) => Reply::Simple("true"),
        Value::Bool(false) => Reply::Simple("false"),
        Value::Null => NULL,
        Value::Number(n) => n
            .as_i64()
            .map_or_else(|| Reply::bulk(text::number(n)), Reply::Integer),
        Value::String(text) => {
            work.reply(16 + text.len())?;
            return Ok(Reply::bulk(text.clone()));
        }
    };
    work.reply(scalar.encoded_upper_bound())?;
    Ok(scalar)
}
