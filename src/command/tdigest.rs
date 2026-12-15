use bytes::Bytes;

use super::{Command, DataCommand, MANY, Spec, invalid_int};
use crate::command::strings::float;
use crate::resp::Reply;

pub(crate) const MAX_COMPRESSION: u16 = 1000;

#[derive(Debug)]
pub(crate) enum Query {
    Quantile(Vec<f64>),
    Cdf(Vec<f64>),
    Rank(Vec<(Bytes, f64)>, bool),
    ByRank(Vec<(Bytes, i64)>, bool),
    TrimmedMean(f64, f64),
}

#[derive(Debug)]
pub(crate) enum TDigestCommand {
    Create(u16),
    Add(Vec<f64>),
    Info,
    Extreme(bool),
    Reset,
    Query(Query),
    Merge {
        sources: Vec<Bytes>,
        compression: Option<u16>,
        overwrite: bool,
    },
}

use TDigestCommand::*;

pub(super) static SPECS: &[Spec] = &[
    spec!("tdigest.add", -3, MANY, 1, 1, true, |args| {
        single(args, |args| {
            values(args, |value| value.is_finite()).map(Add)
        })
    }),
    spec!("tdigest.byrank", -3, MANY, 1, 1, false, |a| by_rank(
        a, false
    )),
    spec!("tdigest.byrevrank", -3, MANY, 1, 1, false, |a| by_rank(
        a, true
    )),
    spec!("tdigest.cdf", -3, MANY, 1, 1, false, |args| {
        single(args, |args| {
            values(args, |value| !value.is_nan()).map(|values| Query(Query::Cdf(values)))
        })
    }),
    spec!("tdigest.create", -2, MANY, 1, 1, true, |args| single(
        args, create
    )),
    spec!("tdigest.info", 2, 1, 1, 1, false, |a| single(a, |_| Ok(
        Info
    ))),
    spec!("tdigest.max", 2, 1, 1, 1, false, |a| single(a, |_| Ok(
        Extreme(false)
    ))),
    Spec {
        key_query: Some(merge_keys),
        ..spec!("tdigest.merge", -4, MANY, 0, 0, true, |args| single(
            args, merge
        ))
    },
    spec!("tdigest.min", 2, 1, 1, 1, false, |a| single(a, |_| Ok(
        Extreme(true)
    ))),
    spec!("tdigest.quantile", -3, MANY, 1, 1, false, |a| {
        single(a, |args| {
            values(args, |_| true).map(|values| Query(Query::Quantile(values)))
        })
    }),
    spec!("tdigest.rank", -3, MANY, 1, 1, false, |a| rank(a, false)),
    spec!("tdigest.reset", 2, 1, 1, 1, true, |a| single(a, |_| Ok(
        Reset
    ))),
    spec!("tdigest.revrank", -3, MANY, 1, 1, false, |a| rank(a, true)),
    spec!("tdigest.trimmed_mean", 4, 3, 1, 1, false, |a| single(
        a,
        trimmed_mean
    )),
];

fn single(
    mut args: Vec<Bytes>,
    parse: impl FnOnce(Vec<Bytes>) -> Result<TDigestCommand, Reply>,
) -> Result<Command, Reply> {
    let key = args.remove(0);
    Ok(Command::Data(DataCommand::TDigest(key, parse(args)?)))
}

fn values(args: Vec<Bytes>, valid: impl Fn(f64) -> bool) -> Result<Vec<f64>, Reply> {
    args.into_iter()
        .map(|value| {
            float(&value).and_then(|number| {
                if valid(number) {
                    Ok(number)
                } else {
                    Err(Reply::error("ERR value is not a valid float"))
                }
            })
        })
        .collect()
}

fn rank(args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    single(args, |args| {
        let values = args
            .into_iter()
            .map(|arg| Ok((arg.clone(), float(&arg)?)))
            .collect::<Result<_, Reply>>()?;
        Ok(Query(Query::Rank(values, reverse)))
    })
}

fn by_rank(args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    single(args, |args| {
        let ranks = args
            .into_iter()
            .map(|arg| {
                let rank = i32::try_from(decimal(&arg)?).map_err(|_| invalid_int())?;
                if rank < 0 {
                    return Err(Reply::error("ERR rank needs to be non-negative"));
                }
                Ok((arg, i64::from(rank)))
            })
            .collect::<Result<_, Reply>>()?;
        Ok(Query(Query::ByRank(ranks, reverse)))
    })
}

fn decimal(value: &[u8]) -> Result<i64, Reply> {
    let text = std::str::from_utf8(value).map_err(|_| invalid_int())?;
    if text.starts_with('+') {
        return Err(invalid_int());
    }
    text.parse().map_err(|_| invalid_int())
}

fn no_args() -> Reply {
    Reply::error("ERR wrong number of arguments")
}

fn compression(value: &[u8], create: bool) -> Result<u16, Reply> {
    let parsed = decimal(value)
        .ok()
        .filter(|&n| {
            if create {
                i32::try_from(n).is_ok()
            } else {
                u32::try_from(n).is_ok()
            }
        })
        .ok_or_else(|| Reply::error("ERR error parsing compression parameter"))?;
    if create && parsed <= 0 {
        return Err(Reply::error(
            "ERR compression parameter needs to be a positive integer",
        ));
    }
    if !(1..=i64::from(MAX_COMPRESSION)).contains(&parsed) {
        return Err(Reply::error("ERR compression must be between 1 and 1000"));
    }
    Ok(parsed as u16)
}

fn create(args: Vec<Bytes>) -> Result<TDigestCommand, Reply> {
    match args.as_slice() {
        [] => Ok(Create(100)),
        [keyword, value] if keyword.eq_ignore_ascii_case(b"COMPRESSION") => {
            compression(value, true).map(Create)
        }
        _ => Err(no_args()),
    }
}

fn source_count(arg: &[u8], available: usize) -> Result<usize, Reply> {
    let count = decimal(arg).map_err(|_| Reply::error("ERR error parsing numkeys"))?;
    if count <= 0 {
        return Err(Reply::error("ERR numkeys need to be a positive integer"));
    }
    usize::try_from(count)
        .ok()
        .filter(|&count| count <= available)
        .ok_or_else(no_args)
}

fn merge(mut args: Vec<Bytes>) -> Result<TDigestCommand, Reply> {
    let count = source_count(&args[0], args.len() - 1)?;
    let mut options = args.drain(count + 1..);
    let mut selected = None;
    let mut overwrite = false;
    while let Some(option) = options.next() {
        if selected.is_some() && overwrite {
            return Err(no_args());
        }
        if option.eq_ignore_ascii_case(b"COMPRESSION") && selected.is_none() {
            selected = Some(compression(&options.next().ok_or_else(no_args)?, false)?);
        } else if option.eq_ignore_ascii_case(b"OVERRIDE") && !overwrite {
            overwrite = true;
        } else if option.eq_ignore_ascii_case(b"OVERRIDE")
            || option.eq_ignore_ascii_case(b"COMPRESSION")
        {
            return Err(no_args());
        } else {
            return Err(Reply::error("ERR wrong keyword"));
        }
    }
    drop(options);
    args.remove(0);
    Ok(Merge {
        sources: args,
        compression: selected,
        overwrite,
    })
}

fn merge_keys(_: &Spec, args: &[Bytes]) -> Reply {
    let count = source_count(&args[1], args.len() - 2).unwrap_or_default();
    Reply::Array(
        std::iter::once(&args[0])
            .chain(&args[2..2 + count])
            .cloned()
            .map(Reply::bulk)
            .collect(),
    )
}

fn trimmed_mean(args: Vec<Bytes>) -> Result<TDigestCommand, Reply> {
    let parse = |arg, message| {
        float(arg)
            .ok()
            .filter(|n| !n.is_nan())
            .ok_or_else(|| Reply::error(message))
    };
    let low = parse(&args[0][..], "ERR error parsing low_cut_percentile")?;
    let high = parse(&args[1][..], "ERR error parsing high_cut_percentile")?;
    if !(0.0..=1.0).contains(&low) || !(0.0..=1.0).contains(&high) {
        return Err(Reply::error(
            "ERR low_cut_percentile and high_cut_percentile should be in [0,1]",
        ));
    }
    if low >= high {
        return Err(Reply::error(
            "ERR low_cut_percentile should be lower than high_cut_percentile",
        ));
    }
    Ok(Query(Query::TrimmedMean(low, high)))
}
