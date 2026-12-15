use super::blocking::{self, Blocking, Operation};
use super::{Command, DataCommand, MANY, Spec, collection, integer, syntax};
use crate::collections::Collection::List as Lists;
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum List {
    Push {
        left: bool,
        existing: bool,
        values: Vec<Bytes>,
    },
    Pop {
        left: bool,
        count: Option<i64>,
    },
    Count,
    Range {
        start: i64,
        end: i64,
    },
    Trim {
        start: i64,
        end: i64,
    },
    Remove {
        count: i64,
        value: Bytes,
    },
    // These two commands look up the key before validating the index.
    Index(Bytes),
    Set {
        index: Bytes,
        value: Bytes,
    },
    Insert {
        before: bool,
        pivot: Bytes,
        value: Bytes,
    },
    Position {
        value: Bytes,
        rank: i64,
        count: Option<i64>,
        max_len: i64,
    },
    Move {
        destination: Bytes,
        from_left: bool,
        to_left: bool,
    },
    MultiPop {
        remaining_keys: Vec<Bytes>,
        left: bool,
        count: i64,
    },
    Sort(SortOptions),
}

#[derive(Debug)]
pub(crate) struct SortOptions {
    pub(crate) alpha: bool,
    pub(crate) descending: bool,
    pub(crate) offset: i64,
    pub(crate) count: i64,
    pub(crate) by: Option<SortPattern>,
    pub(crate) get: Vec<SortPattern>,
    pub(crate) destination: Option<Bytes>,
}

#[derive(Debug)]
pub(crate) enum SortPattern {
    Item,
    Lookup {
        prefix: Bytes,
        suffix: Bytes,
        field: Option<Bytes>,
    },
    Literal,
}

impl SortPattern {
    fn parse(pattern: Bytes, get: bool) -> Self {
        if get && pattern.as_ref() == b"#" {
            return Self::Item;
        }
        let Some(star) = pattern.iter().position(|&byte| byte == b'*') else {
            return Self::Literal;
        };
        let tail = pattern.slice(star + 1..);
        let arrow = tail.windows(2).position(|pair| pair == b"->");
        Self::Lookup {
            prefix: pattern.slice(..star),
            suffix: tail.slice(..arrow.unwrap_or(tail.len())),
            field: arrow.map(|arrow| tail.slice(arrow + 2..)),
        }
    }
}

pub(super) static SPECS: &[Spec] = &[
    spec!("lpush", -3, MANY, 1, 1, true, |a| list_push(a, true, false)),
    spec!("rpush", -3, MANY, 1, 1, true, |a| list_push(
        a, false, false
    )),
    spec!("lpop", -2, 2, 1, 1, true, |a| list_pop(a, true)),
    spec!("rpop", -2, 2, 1, 1, true, |a| list_pop(a, false)),
    spec!("llen", 2, 1, 1, 1, false, |a| collection(
        a[0].clone(),
        Lists(List::Count)
    )),
    spec!("lrange", 4, 3, 1, 1, false, |a| collection(
        a[0].clone(),
        Lists(List::Range {
            start: integer(&a[1])?,
            end: integer(&a[2])?
        })
    )),
    spec!("ltrim", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Lists(List::Trim {
            start: integer(&a[1])?,
            end: integer(&a[2])?
        })
    )),
    spec!("lrem", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Lists(List::Remove {
            count: integer(&a[1])?,
            value: a[2].clone()
        })
    )),
    spec!("lindex", 3, 2, 1, 1, false, |a| collection(
        a[0].clone(),
        Lists(List::Index(a[1].clone()))
    )),
    spec!("lset", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Lists(List::Set {
            index: a[1].clone(),
            value: a[2].clone()
        })
    )),
    spec!("linsert", 5, 4, 1, 1, true, |a| {
        let before = if a[1].eq_ignore_ascii_case(b"BEFORE") {
            true
        } else if a[1].eq_ignore_ascii_case(b"AFTER") {
            false
        } else {
            return Err(syntax());
        };
        collection(
            a[0].clone(),
            Lists(List::Insert {
                before,
                pivot: a[2].clone(),
                value: a[3].clone(),
            }),
        )
    }),
    spec!("lpos", -3, MANY, 1, 1, false, list_position),
    spec!("lpushx", -3, MANY, 1, 1, true, |a| list_push(a, true, true)),
    spec!("rpushx", -3, MANY, 1, 1, true, |a| list_push(
        a, false, true
    )),
    spec!("lmove", 5, 4, 2, 1, true, |a| list_move(
        &a,
        end(&a[2])?,
        end(&a[3])?
    )),
    spec!("rpoplpush", 3, 2, 2, 1, true, |a| list_move(
        &a, false, true
    )),
    Spec {
        key_query: Some(get_keys),
        ..spec!("lmpop", -4, MANY, 0, 0, true, list_multi_pop)
    },
    Spec {
        blocking: true,
        ..spec!("blpop", -3, MANY, -2, 1, true, |a| blocking_pop(a, true))
    },
    Spec {
        blocking: true,
        ..spec!("brpop", -3, MANY, -2, 1, true, |a| blocking_pop(a, false))
    },
    Spec {
        blocking: true,
        ..spec!("blmove", 6, 5, 2, 1, true, |a| blocking_move(
            &a,
            end(&a[2])?,
            end(&a[3])?
        ))
    },
    Spec {
        blocking: true,
        ..spec!("brpoplpush", 4, 3, 2, 1, true, |a| blocking_move(
            &a, false, true
        ))
    },
    Spec {
        blocking: true,
        key_query: Some(blocking::get_keys),
        ..spec!("blmpop", -5, MANY, 0, 0, true, |mut a| {
            let timeout = blocking::seconds(&a.remove(0))?;
            let (keys, left, count) = multi_pop_args(&a)?;
            Blocking::parse(
                keys.to_vec(),
                timeout,
                Operation::ListPop {
                    left,
                    count: Some(count),
                },
            )
        })
    },
    Spec {
        key_query: Some(get_keys),
        ..spec!("sort", -2, MANY, 1, 1, true, |a| parse_sort(a, false))
    },
    Spec {
        key_query: Some(get_keys),
        ..spec!("sort_ro", -2, MANY, 1, 1, false, |a| parse_sort(a, true))
    },
];

fn list_push(mut args: Vec<Bytes>, left: bool, existing: bool) -> Result<Command, Reply> {
    let key = args.remove(0);
    collection(
        key,
        Lists(List::Push {
            left,
            existing,
            values: args,
        }),
    )
}

fn list_pop(args: Vec<Bytes>, left: bool) -> Result<Command, Reply> {
    let count = args.get(1).map(|bytes| integer(bytes)).transpose()?;
    if count.is_some_and(|count| count < 0) {
        return Err(Reply::error("ERR value is out of range, must be positive"));
    }
    collection(args[0].clone(), Lists(List::Pop { left, count }))
}

fn list_position(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut rank = 1;
    let mut count = None;
    let mut max_len = 0;
    let mut options = args[2..].chunks_exact(2);
    if !options.remainder().is_empty() {
        return Err(syntax());
    }
    for pair in &mut options {
        let [option, arg] = pair else { unreachable!() };
        if option.eq_ignore_ascii_case(b"RANK") {
            rank = integer(arg)?;
            if rank == 0 {
                return Err(Reply::error(
                    "ERR RANK can't be zero: use 1 to start from the first match, 2 from the second ... or use negative to start from the end of the list",
                ));
            }
            if rank == i64::MIN {
                return Err(Reply::error(
                    "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
                ));
            }
        } else if option.eq_ignore_ascii_case(b"COUNT") {
            let n = integer(arg)?;
            if n < 0 {
                return Err(Reply::error("ERR COUNT can't be negative"));
            }
            count = Some(n);
        } else if option.eq_ignore_ascii_case(b"MAXLEN") {
            max_len = integer(arg)?;
            if max_len < 0 {
                return Err(Reply::error("ERR MAXLEN can't be negative"));
            }
        } else {
            return Err(syntax());
        }
    }
    collection(
        args[0].clone(),
        Lists(List::Position {
            value: args[1].clone(),
            rank,
            count,
            max_len,
        }),
    )
}

fn end(value: &[u8]) -> Result<bool, Reply> {
    if value.eq_ignore_ascii_case(b"LEFT") {
        Ok(true)
    } else if value.eq_ignore_ascii_case(b"RIGHT") {
        Ok(false)
    } else {
        Err(syntax())
    }
}

fn list_move(args: &[Bytes], from_left: bool, to_left: bool) -> Result<Command, Reply> {
    collection(
        args[0].clone(),
        Lists(List::Move {
            destination: args[1].clone(),
            from_left,
            to_left,
        }),
    )
}

fn positive(value: &[u8], message: &'static str) -> Result<i64, Reply> {
    integer(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| Reply::error(message))
}

fn list_multi_pop(args: Vec<Bytes>) -> Result<Command, Reply> {
    let (keys, left, count) = multi_pop_args(&args)?;
    collection(
        keys[0].clone(),
        Lists(List::MultiPop {
            remaining_keys: keys[1..].to_vec(),
            left,
            count,
        }),
    )
}

fn multi_pop_args(args: &[Bytes]) -> Result<(&[Bytes], bool, i64), Reply> {
    let numkeys = positive(&args[0], "ERR numkeys should be greater than 0")?;
    if numkeys > (args.len() - 2) as i64 {
        return Err(syntax());
    }
    let numkeys = numkeys as usize;
    let left = end(&args[numkeys + 1])?;
    let count = match &args[numkeys + 2..] {
        [] => 1,
        [option, value] if option.eq_ignore_ascii_case(b"COUNT") => {
            positive(value, "ERR count should be greater than 0")?
        }
        _ => return Err(syntax()),
    };
    Ok((&args[1..numkeys + 1], left, count))
}

fn blocking_pop(mut keys: Vec<Bytes>, left: bool) -> Result<Command, Reply> {
    let timeout = blocking::seconds(&keys.pop().unwrap())?;
    Blocking::parse(keys, timeout, Operation::ListPop { left, count: None })
}

fn blocking_move(args: &[Bytes], from_left: bool, to_left: bool) -> Result<Command, Reply> {
    Blocking::parse(
        vec![args[0].clone()],
        blocking::seconds(args.last().unwrap())?,
        Operation::ListMove {
            destination: args[1].clone(),
            from_left,
            to_left,
        },
    )
}

fn parse_sort(args: Vec<Bytes>, read_only: bool) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let source = args.next().unwrap();
    let mut options = SortOptions {
        alpha: false,
        descending: false,
        offset: 0,
        count: -1,
        by: None,
        get: Vec::new(),
        destination: None,
    };
    while let Some(option) = args.next() {
        if option.eq_ignore_ascii_case(b"ALPHA") {
            options.alpha = true;
        } else if option.eq_ignore_ascii_case(b"ASC") {
            options.descending = false;
        } else if option.eq_ignore_ascii_case(b"DESC") {
            options.descending = true;
        } else if option.eq_ignore_ascii_case(b"LIMIT") {
            let offset = args.next().ok_or_else(syntax)?;
            let count = args.next().ok_or_else(syntax)?;
            options.offset = integer(&offset)?.max(0);
            options.count = integer(&count)?;
        } else if option.eq_ignore_ascii_case(b"BY") {
            options.by = Some(SortPattern::parse(args.next().ok_or_else(syntax)?, false));
        } else if option.eq_ignore_ascii_case(b"GET") {
            options
                .get
                .push(SortPattern::parse(args.next().ok_or_else(syntax)?, true));
        } else if !read_only && option.eq_ignore_ascii_case(b"STORE") {
            options.destination = Some(args.next().ok_or_else(syntax)?);
        } else {
            return Err(syntax());
        }
    }
    collection(source, Lists(List::Sort(options)))
}

fn get_keys(spec: &Spec, args: &[Bytes]) -> Reply {
    let Ok(Command::Data(DataCommand::Collection(source, Lists(command)))) =
        (spec.parse)(args.to_vec())
    else {
        return Reply::error("ERR Invalid arguments specified for command");
    };
    let mut keys = vec![Reply::bulk(source)];
    match command {
        List::MultiPop { remaining_keys, .. } => {
            keys.extend(remaining_keys.into_iter().map(Reply::bulk));
        }
        List::Sort(options) => {
            keys.extend(options.destination.into_iter().map(Reply::bulk));
        }
        _ => unreachable!("only commands with dynamic list keys use this path"),
    }
    Reply::Array(keys)
}
