use bytes::Bytes;

use super::{Command, DataCommand, MANY, Spec};
use crate::resp::Reply;
use crate::search::{
    Definition, Field, FieldKind, Kind, MAX_FIELDS, MAX_IDENTIFIER, MAX_PREFIXES, limit,
};

pub(super) static SPECS: &[Spec] = &[
    spec!("ft.create", -2, MANY, 0, 0, true, |args| create(args)
        .map(command)),
    spec!("ft.dropindex", 2, 1, 0, 0, true, |mut args| Ok(command(
        Request::Drop(args.remove(0))
    ))),
    spec!("ft._list", 1, 0, 0, 0, false, |_| Ok(command(
        Request::List
    ))),
    spec!("ft.info", 2, 1, 0, 0, false, |mut args| Ok(command(
        Request::Info(args.remove(0))
    ))),
    spec!("ft.tagvals", 3, 2, 0, 0, false, |mut args| {
        let field = args.pop().unwrap();
        Ok(command(Request::Tags(args.pop().unwrap(), field)))
    }),
    spec!("ft.search", -3, MANY, 0, 0, false, |args| query(
        args, false, false
    )),
    spec!("ft.explain", -3, MANY, 0, 0, false, |args| query(
        args, false, true
    )),
    spec!("ft.searchsql", -2, MANY, 0, 0, false, |args| query(
        args, true, false
    )),
    spec!("ft.explainsql", -2, MANY, 0, 0, false, |args| query(
        args, true, true
    )),
];

#[derive(Debug)]
pub(crate) enum Request {
    Create(Bytes, Definition),
    Drop(Bytes),
    List,
    Info(Bytes),
    Tags(Bytes, Bytes),
    Query(Query),
}

#[derive(Debug)]
pub(crate) struct Query {
    pub(crate) index: Option<Bytes>,
    pub(crate) text: Bytes,
    pub(crate) params: Vec<(Bytes, Bytes)>,
    pub(crate) projection: Vec<Bytes>,
    pub(crate) sort: Option<(Bytes, bool)>,
    pub(crate) limit: Option<(usize, usize)>,
    pub(crate) explain: bool,
}

pub(crate) fn ddl(name: &[u8]) -> Option<&'static str> {
    if name.eq_ignore_ascii_case(b"ft.create") {
        Some("FT.CREATE")
    } else if name.eq_ignore_ascii_case(b"ft.dropindex") {
        Some("FT.DROPINDEX")
    } else {
        None
    }
}

fn command(request: Request) -> Command {
    Command::Data(DataCommand::Search(request))
}

fn take(args: &mut std::vec::IntoIter<Bytes>) -> Result<Bytes, Reply> {
    args.next()
        .ok_or_else(|| Reply::error("ERR no more item to parse"))
}

fn count(raw: &[u8]) -> Result<usize, Reply> {
    std::str::from_utf8(raw)
        .ok()
        .filter(|s| s.as_bytes().first().is_some_and(u8::is_ascii_digit))
        .and_then(|s| s.parse().ok())
        .ok_or_else(|| Reply::error("ERR not started as an integer"))
}

fn create(args: Vec<Bytes>) -> Result<Request, Reply> {
    let mut args = args.into_iter();
    let name = take(&mut args)?;
    if name.len() > MAX_IDENTIFIER {
        return Err(limit());
    }

    let mut kind = Kind::Hash;
    let mut prefixes = Vec::new();
    let mut section = args.next().unwrap_or_default();
    if section.eq_ignore_ascii_case(b"on") {
        let target = args.next().unwrap_or_default();
        kind = if target.eq_ignore_ascii_case(b"hash") {
            Kind::Hash
        } else if target.eq_ignore_ascii_case(b"json") {
            Kind::Json
        } else {
            return Err(Reply::error("ERR expect HASH or JSON after ON"));
        };
        section = args.next().unwrap_or_default();
    }
    if section.eq_ignore_ascii_case(b"prefix") {
        let n = count(&take(&mut args)?)?;
        if n > MAX_PREFIXES {
            return Err(limit());
        }
        for _ in 0..n {
            let prefix = take(&mut args)?;
            if prefix.len() > MAX_IDENTIFIER {
                return Err(limit());
            }
            prefixes.push(prefix.to_vec());
        }
        section = args.next().unwrap_or_default();
    }
    if !section.eq_ignore_ascii_case(b"schema") {
        return Err(Reply::error("ERR expect SCHEMA section for this index"));
    }

    let mut fields: Vec<Field> = Vec::new();
    while let Some(name) = args.next() {
        if fields.len() >= MAX_FIELDS || name.len() > MAX_IDENTIFIER {
            return Err(limit());
        }
        let ty = args.next().unwrap_or_default();
        let mut no_index = false;
        let mut field = if ty.eq_ignore_ascii_case(b"numeric") {
            FieldKind::Numeric
        } else if ty.eq_ignore_ascii_case(b"tag") {
            FieldKind::Tag {
                separator: b',',
                case_sensitive: false,
            }
        } else if ty.eq_ignore_ascii_case(b"vector") {
            return Err(Reply::error(
                "ERR Kvslate does not support VECTOR search indexes",
            ));
        } else {
            return Err(Reply::error("ERR expect field type TAG, NUMERIC or VECTOR"));
        };
        while let Some(option) = args.as_slice().first() {
            if option.eq_ignore_ascii_case(b"noindex") {
                args.next();
                no_index = true;
            } else if let FieldKind::Tag {
                separator,
                case_sensitive,
            } = &mut field
            {
                if option.eq_ignore_ascii_case(b"casesensitive") {
                    args.next();
                    *case_sensitive = true;
                } else if option.eq_ignore_ascii_case(b"separator") {
                    args.next();
                    let raw = take(&mut args)?;
                    if raw.len() != 1 {
                        return Err(Reply::error(
                            "ERR only one character separator is supported",
                        ));
                    }
                    *separator = raw[0];
                } else {
                    break;
                }
            } else {
                break;
            }
        }
        if !fields.iter().any(|field| field.name == name.as_ref()) {
            fields.push(Field {
                name: name.to_vec(),
                kind: field,
                no_index,
            });
        }
    }
    fields.sort_unstable_by(|a, b| a.name.cmp(&b.name));
    Ok(Request::Create(
        name,
        Definition {
            kind,
            prefixes,
            fields,
        },
    ))
}

fn query(args: Vec<Bytes>, sql: bool, explain: bool) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let mut query = Query {
        index: if sql { None } else { Some(take(&mut args)?) },
        text: take(&mut args)?,
        params: Vec::new(),
        projection: Vec::new(),
        sort: None,
        limit: None,
        explain,
    };
    while let Some(option) = args.next() {
        if option.eq_ignore_ascii_case(b"params") {
            let n = count(&take(&mut args)?)?;
            if n % 2 != 0 {
                return Err(Reply::error("ERR nargs of PARAMS must be multiple of 2"));
            }
            for _ in 0..n / 2 {
                let key = take(&mut args)?;
                let value = take(&mut args)?;
                if !query.params.iter().any(|(old, _)| *old == key) {
                    query.params.push((key, value));
                }
            }
        } else if !sql && option.eq_ignore_ascii_case(b"sortby") {
            let field = take(&mut args)?;
            let mut descending = false;
            if let Some(dir) = args.as_slice().first() {
                descending = dir.eq_ignore_ascii_case(b"desc");
                if descending || dir.eq_ignore_ascii_case(b"asc") {
                    args.next();
                }
            }
            query.sort = Some((field, descending));
        } else if !sql && option.eq_ignore_ascii_case(b"limit") {
            let start = count(&take(&mut args)?)?;
            let count = count(&take(&mut args)?)?;
            query.limit = Some((start, count));
        } else if !sql && option.eq_ignore_ascii_case(b"return") {
            let n = count(&take(&mut args)?)?;
            if n > MAX_FIELDS {
                return Err(limit());
            }
            query.projection = (0..n).map(|_| take(&mut args)).collect::<Result<_, _>>()?;
        } else if !sql && option.eq_ignore_ascii_case(b"dialect") {
            if count(&take(&mut args)?)? != 2 {
                return Err(Reply::error("ERR only DIALECT 2 is supported currently"));
            }
        } else {
            return Err(super::syntax());
        }
    }
    Ok(command(Request::Query(query)))
}
