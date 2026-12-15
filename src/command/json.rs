use super::{Command, DataCommand, MANY, Spec};
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum JsonCommand {
    Set(Bytes, Bytes, Bytes),
    Get(Bytes, Vec<Bytes>),
    Del(Bytes, Bytes),
    Type(Bytes, Bytes),
    Scalar(Bytes, Bytes, Scalar),
    Array(Bytes, Bytes, Array),
    Object(Bytes, Bytes, Object),
    Mget(Vec<Bytes>, Bytes),
    Mset(Vec<(Bytes, Bytes, Bytes)>),
    Merge(Bytes, Bytes, Bytes),
    Diagnostic(Bytes, Diagnostic),
}

#[derive(Debug)]
pub(crate) enum Diagnostic {
    Info,
    Resp(Option<Bytes>),
    Memory(Option<Bytes>),
}

#[derive(Debug)]
pub(crate) enum Object {
    Keys,
    Len { explicit: bool },
    Clear,
}

#[derive(Debug)]
pub(crate) enum Array {
    Append(Vec<Bytes>),
    Insert(i64, Vec<Bytes>),
    Index(Bytes, i64, i64),
    Len,
    Pop(i64),
    Trim(i64, i64),
}

#[derive(Debug)]
pub(crate) enum Scalar {
    Increment(Bytes),
    Multiply(Bytes),
    StrAppend(Bytes),
    StrLen { explicit: bool },
    Toggle,
}

const ROOT: Bytes = Bytes::from_static(b"$");

fn optional_path(args: &mut impl Iterator<Item = Bytes>) -> Result<Bytes, Reply> {
    let path = args.next().unwrap_or(ROOT);
    if args.next().is_some() {
        return Err(Reply::error(
            "ERR The number of arguments is more than expected",
        ));
    }
    Ok(path)
}

fn parse(args: Vec<Bytes>, operation: u8) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let key = args.next().unwrap();
    let command = match operation {
        0 => JsonCommand::Set(key, args.next().unwrap(), args.next().unwrap()),
        1 => JsonCommand::Get(key, args.collect()),
        2 => JsonCommand::Del(key, optional_path(&mut args)?),
        _ => JsonCommand::Type(key, optional_path(&mut args)?),
    };
    Ok(Command::Data(DataCommand::Json(command)))
}

fn scalar(
    mut args: Vec<Bytes>,
    operation: impl FnOnce(Vec<Bytes>) -> Result<(Bytes, Scalar), Reply>,
) -> Result<Command, Reply> {
    let key = args.remove(0);
    let (path, operation) = operation(args)?;
    Ok(Command::Data(DataCommand::Json(JsonCommand::Scalar(
        key, path, operation,
    ))))
}

fn array(
    mut args: Vec<Bytes>,
    operation: impl FnOnce(Vec<Bytes>) -> Result<(Bytes, Array), Reply>,
) -> Result<Command, Reply> {
    let key = args.remove(0);
    let (path, operation) = operation(args)?;
    Ok(Command::Data(DataCommand::Json(JsonCommand::Array(
        key, path, operation,
    ))))
}

fn index(arg: &Bytes) -> Result<i64, Reply> {
    std::str::from_utf8(arg)
        .ok()
        .and_then(|n| n.parse().ok())
        .ok_or_else(super::invalid_int)
}

fn object(mut args: Vec<Bytes>, op: Object) -> Result<Command, Reply> {
    let key = args.remove(0);
    let path = match op {
        Object::Len { .. } => optional_path(&mut args.into_iter())?,
        _ => args.into_iter().next().unwrap_or(ROOT),
    };
    Ok(Command::Data(DataCommand::Json(JsonCommand::Object(
        key, path, op,
    ))))
}

pub(super) static SPECS: &[Spec] = &[
    spec!("json.set", 4, 3, 1, 1, true, |a| parse(a, 0)),
    spec!("json.get", -2, MANY, 1, 1, false, |a| parse(a, 1)),
    spec!("json.del", -2, MANY, 1, 1, true, |a| parse(a, 2)),
    spec!("json.type", -2, MANY, 1, 1, false, |a| parse(a, 3)),
    spec!("json.numincrby", 4, 3, 1, 1, true, |a| scalar(
        a,
        |mut a| {
            let arg = a.pop().unwrap();
            Ok((a.pop().unwrap(), Scalar::Increment(arg)))
        }
    )),
    spec!("json.nummultby", 4, 3, 1, 1, true, |a| scalar(
        a,
        |mut a| {
            let arg = a.pop().unwrap();
            Ok((a.pop().unwrap(), Scalar::Multiply(arg)))
        }
    )),
    spec!("json.strappend", -3, MANY, 1, 1, true, |a| scalar(
        a,
        |mut a| {
            let arg = a.pop().unwrap();
            Ok((optional_path(&mut a.into_iter())?, Scalar::StrAppend(arg)))
        }
    )),
    spec!("json.strlen", -2, MANY, 1, 1, false, |a| scalar(a, |a| {
        let explicit = !a.is_empty();
        Ok((
            optional_path(&mut a.into_iter())?,
            Scalar::StrLen { explicit },
        ))
    })),
    spec!("json.toggle", -2, MANY, 1, 1, true, |a| scalar(a, |a| {
        Ok((a.into_iter().next().unwrap_or(ROOT), Scalar::Toggle))
    })),
    spec!("json.arrappend", -4, MANY, 1, 1, true, |a| array(
        a,
        |mut a| {
            let path = a.remove(0);
            Ok((path, Array::Append(a)))
        }
    )),
    spec!("json.arrinsert", -5, MANY, 1, 1, true, |a| array(
        a,
        |mut a| {
            let path = a.remove(0);
            let index =
                i64::from(i32::try_from(index(&a.remove(0))?).map_err(|_| super::invalid_int())?);
            Ok((path, Array::Insert(index, a)))
        }
    )),
    spec!("json.arrindex", -4, MANY, 1, 1, false, |a| array(a, |a| {
        let mut a = a.into_iter();
        let path = a.next().unwrap();
        let needle = a.next().unwrap();
        let start = a.next().as_ref().map(index).transpose()?.unwrap_or(0);
        let stop = a.next().as_ref().map(index).transpose()?.unwrap_or(0);
        if a.next().is_some() {
            return Err(Reply::error("ERR wrong number of arguments"));
        }
        Ok((path, Array::Index(needle, start, stop)))
    })),
    spec!("json.arrlen", -2, MANY, 1, 1, false, |a| array(a, |a| {
        Ok((optional_path(&mut a.into_iter())?, Array::Len))
    })),
    spec!("json.arrpop", -2, MANY, 1, 1, true, |a| array(a, |a| {
        let mut a = a.into_iter();
        let path = a.next().unwrap_or(ROOT);
        let i = a.next().as_ref().map(index).transpose()?.unwrap_or(-1);
        if a.next().is_some() {
            return Err(Reply::error("ERR wrong number of arguments"));
        }
        Ok((path, Array::Pop(i)))
    })),
    spec!("json.arrtrim", 5, 4, 1, 1, true, |a| array(a, |a| {
        Ok((a[0].clone(), Array::Trim(index(&a[1])?, index(&a[2])?)))
    })),
    spec!("json.objkeys", -2, MANY, 1, 1, false, |a| object(
        a,
        Object::Keys
    )),
    spec!("json.objlen", -2, MANY, 1, 1, false, |a| {
        let explicit = a.len() > 1;
        object(a, Object::Len { explicit })
    }),
    spec!("json.clear", -2, MANY, 1, 1, true, |a| object(
        a,
        Object::Clear
    )),
    spec!("json.mget", -3, MANY, -2, 1, false, |mut a| {
        let path = a.pop().unwrap();
        Ok(Command::Data(DataCommand::Json(JsonCommand::Mget(a, path))))
    }),
    spec!("json.mset", -4, MANY, -3, 3, true, |a| {
        if !a.len().is_multiple_of(3) {
            return Err(Reply::error("ERR wrong number of arguments"));
        }
        let mut tail = a.into_iter();
        let items =
            std::iter::from_fn(|| Some((tail.next()?, tail.next()?, tail.next()?))).collect();
        Ok(Command::Data(DataCommand::Json(JsonCommand::Mset(items))))
    }),
    spec!("json.merge", 4, 3, 1, 1, true, |a| {
        let mut a = a.into_iter();
        Ok(Command::Data(DataCommand::Json(JsonCommand::Merge(
            a.next().unwrap(),
            a.next().unwrap(),
            a.next().unwrap(),
        ))))
    }),
    spec!("json.forget", -2, MANY, 1, 1, true, |a| parse(a, 2)),
    spec!("json.info", 2, 1, 1, 1, false, |mut a| {
        Ok(Command::Data(DataCommand::Json(JsonCommand::Diagnostic(
            a.remove(0),
            Diagnostic::Info,
        ))))
    }),
    spec!("json.resp", -2, MANY, 1, 1, false, |mut a| {
        let key = a.remove(0);
        let explicit = !a.is_empty();
        let path = optional_path(&mut a.into_iter())?;
        Ok(Command::Data(DataCommand::Json(JsonCommand::Diagnostic(
            key,
            Diagnostic::Resp(explicit.then_some(path)),
        ))))
    }),
    Spec {
        first_key: 2,
        ..spec!("json.debug", -3, MANY, 2, 1, false, |mut a| {
            if !a.remove(0).eq_ignore_ascii_case(b"MEMORY") {
                return Err(Reply::error(
                    "ERR Wrong number of arguments for 'json.debug' command",
                ));
            }
            let key = a.remove(0);
            let explicit = !a.is_empty();
            let path = optional_path(&mut a.into_iter())?;
            Ok(Command::Data(DataCommand::Json(JsonCommand::Diagnostic(
                key,
                Diagnostic::Memory(explicit.then_some(path)),
            ))))
        })
    },
];
