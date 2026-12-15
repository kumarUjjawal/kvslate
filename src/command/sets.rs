use super::scans::{CollectionKind, Scan, ScanCommand};
use super::{Command, MANY, Spec, collection, integer, syntax};
use crate::collections::Collection::Set as Sets;
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum Set {
    Add(Vec<Bytes>),
    Remove(Vec<Bytes>),
    Contains(Bytes),
    ContainsMany(Vec<Bytes>),
    Sample(Sample, Option<i64>),
    Move {
        destination: Bytes,
        member: Bytes,
    },
    Algebra {
        operation: Algebra,
        output: AlgebraOutput,
        keys: Vec<Bytes>,
    },
    Count,
    Members,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Sample {
    Pop,
    Random,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Algebra {
    Intersection,
    Union,
    Difference,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum AlgebraOutput {
    Members,
    Store,
    Card(u64),
}

fn parse_algebra(
    mut args: Vec<Bytes>,
    operation: Algebra,
    output: AlgebraOutput,
) -> Result<Command, Reply> {
    let key = if output == AlgebraOutput::Store {
        args.remove(0)
    } else {
        args[0].clone()
    };
    collection(
        key,
        Sets(Set::Algebra {
            operation,
            output,
            keys: args,
        }),
    )
}

fn intercard_key_count(args: &[Bytes]) -> Result<usize, Reply> {
    let count = integer(&args[0])
        .ok()
        .filter(|count| *count > 0)
        .ok_or_else(|| Reply::error("ERR numkeys should be greater than 0"))?;
    if count as u64 >= args.len() as u64 {
        return Err(Reply::error(
            "ERR Number of keys can't be greater than number of args",
        ));
    }
    Ok(count as usize)
}

fn intercard_keys(_: &Spec, args: &[Bytes]) -> Reply {
    let Ok(count) = intercard_key_count(args) else {
        return Reply::error("ERR Invalid arguments specified for command");
    };
    Reply::Array(args[1..=count].iter().cloned().map(Reply::bulk).collect())
}

fn parse_intercard(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let count = intercard_key_count(&args)?;
    let options = args.split_off(1 + count);
    args.remove(0);
    let limit = match options.as_slice() {
        [] => 0,
        [option, value] if option.eq_ignore_ascii_case(b"LIMIT") => integer(value)
            .ok()
            .filter(|limit| *limit >= 0)
            .ok_or_else(|| Reply::error("ERR LIMIT can't be negative"))?,
        _ => return Err(syntax()),
    };
    parse_algebra(
        args,
        Algebra::Intersection,
        AlgebraOutput::Card(limit as u64),
    )
}

fn parse_sample(mut args: Vec<Bytes>, sample: Sample) -> Result<Command, Reply> {
    if args.len() > 2 {
        return Err(syntax());
    }
    let count = args.get(1).map(|arg| integer(arg)).transpose();
    let count = match (sample, count) {
        (Sample::Pop, Err(_) | Ok(Some(..=-1))) => {
            return Err(Reply::error("ERR value is out of range, must be positive"));
        }
        (Sample::Random, Ok(Some(i64::MIN))) => {
            return Err(Reply::error(
                "ERR value is out of range, value must between -9223372036854775807 and 9223372036854775807",
            ));
        }
        (_, count) => count?,
    };
    collection(args.remove(0), Sets(Set::Sample(sample, count)))
}

pub(super) static SPECS: &[Spec] = &[
    spec!("sadd", -3, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        collection(key, Sets(Set::Add(a)))
    }),
    spec!("srem", -3, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        collection(key, Sets(Set::Remove(a)))
    }),
    spec!("sismember", 3, 2, 1, 1, false, |a| collection(
        a[0].clone(),
        Sets(Set::Contains(a[1].clone()))
    )),
    spec!("smismember", -3, MANY, 1, 1, false, |mut a| {
        let key = a.remove(0);
        collection(key, Sets(Set::ContainsMany(a)))
    }),
    spec!("spop", -2, MANY, 1, 1, true, |a| parse_sample(
        a,
        Sample::Pop
    )),
    spec!("srandmember", -2, MANY, 1, 1, false, |a| parse_sample(
        a,
        Sample::Random
    )),
    spec!("smove", 4, 3, 2, 1, true, |a| collection(
        a[0].clone(),
        Sets(Set::Move {
            destination: a[1].clone(),
            member: a[2].clone(),
        })
    )),
    spec!("sinter", -2, MANY, -1, 1, false, |a| parse_algebra(
        a,
        Algebra::Intersection,
        AlgebraOutput::Members
    )),
    spec!("sunion", -2, MANY, -1, 1, false, |a| parse_algebra(
        a,
        Algebra::Union,
        AlgebraOutput::Members
    )),
    spec!("sdiff", -2, MANY, -1, 1, false, |a| parse_algebra(
        a,
        Algebra::Difference,
        AlgebraOutput::Members
    )),
    spec!("sinterstore", -3, MANY, -1, 1, true, |a| parse_algebra(
        a,
        Algebra::Intersection,
        AlgebraOutput::Store
    )),
    spec!("sunionstore", -3, MANY, -1, 1, true, |a| parse_algebra(
        a,
        Algebra::Union,
        AlgebraOutput::Store
    )),
    spec!("sdiffstore", -3, MANY, -1, 1, true, |a| parse_algebra(
        a,
        Algebra::Difference,
        AlgebraOutput::Store
    )),
    Spec {
        key_query: Some(intercard_keys),
        ..spec!("sintercard", -3, MANY, 0, 0, false, parse_intercard)
    },
    spec!("sscan", -3, MANY, 1, 1, false, |args| {
        Scan::parse(args, Some(CollectionKind::Set))
            .map(|scan| Command::Scan(ScanCommand::Scan(scan)))
    }),
    spec!("scard", 2, 1, 1, 1, false, |a| collection(
        a[0].clone(),
        Sets(Set::Count)
    )),
    spec!("smembers", 2, 1, 1, 1, false, |a| collection(
        a[0].clone(),
        Sets(Set::Members)
    )),
];
