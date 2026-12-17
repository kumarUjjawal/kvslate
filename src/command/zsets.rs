use super::blocking::{self, Blocking, Operation as BlockingOperation};
use super::scans::{CollectionKind, Scan, ScanCommand};
use super::{Command, DataCommand, MANY, Spec, collection, integer, syntax};
use crate::collections::Collection::SortedSet as Zsets;
use crate::resp::Reply;
use bytes::Bytes;
use std::ops::{Bound, RangeBounds};

#[derive(Debug)]
pub(crate) enum SortedSet {
    Add(AddOptions, Vec<(f64, Bytes)>),
    Rank {
        member: Bytes,
        reverse: bool,
        score: bool,
    },
    Scores(Vec<Bytes>),
    Random {
        count: Option<i64>,
        scores: bool,
    },
    CountRange(ValueRange),
    Remove(Vec<Bytes>),
    Score(Bytes),
    Count,
    Algebra(Algebra),
    Geo(Geo),
    Range(Selection, bool),
    Pop {
        reverse: bool,
        count: Option<i64>,
    },
    MultiPop {
        rest: Vec<Bytes>,
        reverse: bool,
        count: i64,
    },
    RemoveRange(Selection),
    RangeStore {
        dest: Bytes,
        selection: Selection,
    },
}

#[derive(Debug, Default)]
pub(crate) struct AddOptions {
    pub(crate) nx: bool,
    pub(crate) xx: bool,
    pub(crate) gt: bool,
    pub(crate) lt: bool,
    pub(crate) ch: bool,
    pub(crate) incr: bool,
}

#[derive(Clone, Debug)]
pub(crate) struct Bounds<T> {
    pub(crate) min: Bound<T>,
    pub(crate) max: Bound<T>,
}

impl<T: PartialOrd> Bounds<T> {
    pub(crate) fn is_empty(&self) -> bool {
        match (&self.min, &self.max) {
            (Bound::Included(min), Bound::Included(max)) => min > max,
            (
                Bound::Included(min) | Bound::Excluded(min),
                Bound::Included(max) | Bound::Excluded(max),
            ) => min >= max,
            _ => false,
        }
    }
}

impl<T> RangeBounds<T> for Bounds<T> {
    fn start_bound(&self) -> Bound<&T> {
        self.min.as_ref()
    }

    fn end_bound(&self) -> Bound<&T> {
        self.max.as_ref()
    }
}

#[derive(Clone, Debug)]
pub(crate) enum ValueRange {
    Score(Bounds<f64>),
    Lex(Option<Bounds<Bytes>>),
}

#[derive(Clone, Debug)]
pub(crate) enum RangeMode {
    Rank(i64, i64),
    Value(ValueRange),
}

#[derive(Clone, Debug)]
pub(crate) struct Selection {
    pub(crate) mode: RangeMode,
    pub(crate) reverse: bool,
    pub(crate) offset: i64,
    pub(crate) limit: i64,
}

impl Selection {
    fn all(mode: RangeMode) -> Self {
        Self {
            mode,
            reverse: false,
            offset: 0,
            limit: -1,
        }
    }
}

#[derive(Clone, Copy)]
enum RangeSyntax {
    Any,
    RankReverse,
    Score(bool),
    Lex(bool),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Operation {
    Union,
    Intersect,
    Difference,
}

#[derive(Debug, Default)]
pub(crate) enum Aggregate {
    #[default]
    Sum,
    Min,
    Max,
}

#[derive(Debug)]
pub(crate) enum AlgebraOutput {
    Members { scores: bool },
    Store(Bytes),
    Cardinality(u64),
}

#[derive(Debug)]
pub(crate) struct Algebra {
    pub(crate) keys: Vec<(Bytes, f64)>,
    pub(crate) agg: Aggregate,
    pub(crate) operation: Operation,
    pub(crate) output: AlgebraOutput,
}

pub(crate) const LATITUDE_LIMIT: f64 = 85.05112878;

#[derive(Debug)]
pub(crate) enum Geo {
    Add(AddOptions, Vec<(Coordinates, Bytes)>),
    Positions(Vec<Bytes>, bool),
    Distance(Bytes, Bytes, f64),
    Search(GeoSearch),
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Coordinates {
    pub(crate) longitude: f64,
    pub(crate) latitude: f64,
}

#[derive(Debug)]
pub(crate) enum Origin {
    Position(Coordinates),
    Member(Bytes),
}

#[derive(Debug)]
pub(crate) enum Area {
    Radius(f64),
    Box { width: f64, height: f64 },
}

#[derive(Debug)]
pub(crate) struct GeoSearch {
    pub(crate) origin: Origin,
    pub(crate) area: Area,
    pub(crate) meters_per_unit: f64,
    pub(crate) descending: Option<bool>,
    pub(crate) count: Option<usize>,
    pub(crate) any: bool,
    pub(crate) with_distance: bool,
    pub(crate) with_hash: bool,
    pub(crate) with_coordinates: bool,
    pub(crate) store: Option<Bytes>,
    pub(crate) store_distance: bool,
}

#[derive(Clone, Copy)]
enum GeoSyntax {
    Radius { by_member: bool, read_only: bool },
    Search,
    Store,
}

pub(super) static SPECS: &[Spec] = &[
    spec!("zadd", -4, MANY, 1, 1, true, parse_zadd),
    spec!("zrem", -3, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        collection(key, Zsets(SortedSet::Remove(a)))
    }),
    spec!("zscore", 3, 2, 1, 1, false, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::Score(a[1].clone()))
    )),
    spec!("zcard", 2, 1, 1, 1, false, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::Count)
    )),
    spec!("zrange", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::Any,
        false
    )),
    spec!("zrevrange", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::RankReverse,
        false
    )),
    spec!("zrangebyscore", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::Score(false),
        false
    )),
    spec!("zrevrangebyscore", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::Score(true),
        false
    )),
    spec!("zrangebylex", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::Lex(false),
        false
    )),
    spec!("zrevrangebylex", -4, MANY, 1, 1, false, |a| parse_range(
        a,
        RangeSyntax::Lex(true),
        false
    )),
    spec!("zrangestore", -5, MANY, 2, 1, true, |a| parse_range(
        a,
        RangeSyntax::Any,
        true
    )),
    spec!("zremrangebyrank", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::RemoveRange(Selection::all(RangeMode::Rank(
            integer(&a[1])?,
            integer(&a[2])?
        ))))
    )),
    spec!("zremrangebyscore", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::RemoveRange(Selection::all(RangeMode::Value(
            score_range(&a[1], &a[2])?
        ))))
    )),
    spec!("zremrangebylex", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::RemoveRange(Selection::all(RangeMode::Value(
            lex_range(&a[1], &a[2])?
        ))))
    )),
    spec!("zincrby", 4, 3, 1, 1, true, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::Add(
            AddOptions {
                incr: true,
                ..Default::default()
            },
            vec![(parse_score(&a[1])?, a[2].clone())],
        ))
    )),
    spec!("zrank", -3, 3, 1, 1, false, |a| parse_rank(a, false)),
    spec!("zrevrank", -3, 3, 1, 1, false, |a| parse_rank(a, true)),
    spec!("zmscore", -3, MANY, 1, 1, false, |mut a| {
        let key = a.remove(0);
        collection(key, Zsets(SortedSet::Scores(a)))
    }),
    spec!("zrandmember", -2, 3, 1, 1, false, parse_random),
    spec!("zcount", 4, 3, 1, 1, false, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::CountRange(score_range(&a[1], &a[2])?))
    )),
    spec!("zlexcount", 4, 3, 1, 1, false, |a| collection(
        a[0].clone(),
        Zsets(SortedSet::CountRange(lex_range(&a[1], &a[2])?))
    )),
    spec!("zpopmin", -2, 2, 1, 1, true, |a| parse_pop(a, false)),
    spec!("zpopmax", -2, 2, 1, 1, true, |a| parse_pop(a, true)),
    with_keys(spec!("zmpop", -4, MANY, 0, 0, true, parse_mpop)),
    Spec {
        blocking: true,
        ..spec!("bzpopmin", -3, MANY, -2, 1, true, |a| blocking_pop(
            a, false
        ))
    },
    Spec {
        blocking: true,
        ..spec!("bzpopmax", -3, MANY, -2, 1, true, |a| blocking_pop(a, true))
    },
    Spec {
        blocking: true,
        key_query: Some(blocking::get_keys),
        ..spec!("bzmpop", -5, MANY, 0, 0, true, |mut a| {
            let timeout = blocking::seconds(&a.remove(0))?;
            let (keys, reverse, count) = mpop_args("bzmpop", &a)?;
            Blocking::parse(
                keys.to_vec(),
                timeout,
                BlockingOperation::SortedSetPop {
                    reverse,
                    count: Some(count),
                },
            )
        })
    },
    with_keys(spec!("zinter", -3, MANY, 0, 0, false, |a| parse_algebra(
        "zinter",
        a,
        Operation::Intersect,
        false,
        false
    ))),
    with_keys(spec!("zunion", -3, MANY, 0, 0, false, |a| parse_algebra(
        "zunion",
        a,
        Operation::Union,
        false,
        false
    ))),
    with_keys(spec!("zdiff", -3, MANY, 0, 0, false, |a| parse_algebra(
        "zdiff",
        a,
        Operation::Difference,
        false,
        false
    ))),
    with_keys(spec!("zinterstore", -4, MANY, 0, 0, true, |a| {
        parse_algebra("zinterstore", a, Operation::Intersect, true, false)
    })),
    with_keys(spec!("zunionstore", -4, MANY, 0, 0, true, |a| {
        parse_algebra("zunionstore", a, Operation::Union, true, false)
    })),
    with_keys(spec!(
        "zdiffstore",
        -4,
        MANY,
        0,
        0,
        true,
        |a| parse_algebra("zdiffstore", a, Operation::Difference, true, false)
    )),
    with_keys(spec!("zintercard", -3, MANY, 0, 0, false, |a| {
        parse_algebra("zintercard", a, Operation::Intersect, false, true)
    })),
    spec!("geoadd", -5, MANY, 1, 1, true, parse_geoadd),
    spec!("geopos", -3, MANY, 1, 1, false, |a| parse_positions(
        a, false
    )),
    spec!("geohash", -3, MANY, 1, 1, false, |a| parse_positions(
        a, true
    )),
    spec!("geodist", -4, 4, 1, 1, false, |a| {
        let unit = a
            .get(3)
            .map(|unit| meters_per_unit(unit))
            .transpose()?
            .unwrap_or(1.0);
        collection(
            a[0].clone(),
            Zsets(SortedSet::Geo(Geo::Distance(
                a[1].clone(),
                a[2].clone(),
                unit,
            ))),
        )
    }),
    with_keys(spec!("georadius", -6, MANY, 0, 0, true, |a| {
        parse_geo_search(
            a,
            GeoSyntax::Radius {
                by_member: false,
                read_only: false,
            },
        )
    })),
    spec!("georadius_ro", -6, MANY, 1, 1, false, |a| parse_geo_search(
        a,
        GeoSyntax::Radius {
            by_member: false,
            read_only: true
        }
    )),
    with_keys(spec!("georadiusbymember", -5, MANY, 0, 0, true, |a| {
        parse_geo_search(
            a,
            GeoSyntax::Radius {
                by_member: true,
                read_only: false,
            },
        )
    })),
    spec!("georadiusbymember_ro", -5, MANY, 1, 1, false, |a| {
        parse_geo_search(
            a,
            GeoSyntax::Radius {
                by_member: true,
                read_only: true,
            },
        )
    }),
    spec!("geosearch", -7, MANY, 1, 1, false, |a| parse_geo_search(
        a,
        GeoSyntax::Search
    )),
    spec!(
        "geosearchstore",
        -8,
        MANY,
        2,
        1,
        true,
        |a| parse_geo_search(a, GeoSyntax::Store)
    ),
    spec!("zscan", -3, MANY, 1, 1, false, |args| {
        Scan::parse(args, Some(CollectionKind::SortedSet))
            .map(|scan| Command::Scan(ScanCommand::Scan(scan)))
    }),
];

const fn with_keys(spec: Spec) -> Spec {
    Spec {
        key_query: Some(get_keys),
        ..spec
    }
}

fn get_keys(spec: &Spec, args: &[Bytes]) -> Reply {
    let Ok(Command::Data(DataCommand::Collection(first, Zsets(command)))) =
        (spec.parse)(args.to_vec())
    else {
        return Reply::error("ERR Invalid arguments specified for command");
    };
    let keys: Vec<Bytes> = match command {
        SortedSet::MultiPop { rest, .. } => std::iter::once(first).chain(rest).collect(),
        SortedSet::Algebra(Algebra { keys, output, .. }) => {
            let dest = match output {
                AlgebraOutput::Store(dest) => Some(dest),
                _ => None,
            };
            dest.into_iter()
                .chain(keys.into_iter().map(|(key, _)| key))
                .collect()
        }
        SortedSet::Geo(Geo::Search(GeoSearch { store, .. })) => {
            std::iter::once(first).chain(store).collect()
        }
        _ => unreachable!("only commands with dynamic sorted-set keys use this path"),
    };
    Reply::Array(keys.into_iter().map(Reply::bulk).collect())
}

pub(crate) fn parse_score(bytes: &[u8]) -> Result<f64, Reply> {
    let fail = || Reply::error("ERR value is not a valid float");
    let text = std::str::from_utf8(bytes).map_err(|_| fail())?;
    let score = text.parse::<f64>().map_err(|_| fail())?;
    let underflow = score == 0.0
        && text
            .bytes()
            .take_while(|byte| !matches!(byte, b'e' | b'E'))
            .any(|byte| matches!(byte, b'1'..=b'9'));
    if underflow
        || score.is_nan()
        || score.is_infinite()
            && !text
                .trim_start_matches(['+', '-'])
                .eq_ignore_ascii_case("inf")
            && !text
                .trim_start_matches(['+', '-'])
                .eq_ignore_ascii_case("infinity")
    {
        return Err(fail());
    }
    Ok(if score == 0.0 { 0.0 } else { score })
}

fn parse_zadd(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let key = args.remove(0);
    let mut options = AddOptions::default();
    let parsed = args
        .iter()
        .take_while(|arg| {
            let flag = match arg.to_ascii_uppercase().as_slice() {
                b"NX" => &mut options.nx,
                b"XX" => &mut options.xx,
                b"GT" => &mut options.gt,
                b"LT" => &mut options.lt,
                b"CH" => &mut options.ch,
                b"INCR" => &mut options.incr,
                _ => return false,
            };
            *flag = true;
            true
        })
        .count();
    let args = &args[parsed..];
    if args.is_empty() || !args.len().is_multiple_of(2) {
        return Err(syntax());
    }
    if options.nx && options.xx {
        return Err(Reply::error(
            "ERR XX and NX options at the same time are not compatible",
        ));
    }
    if (options.nx || options.gt) && options.lt || options.nx && options.gt {
        return Err(Reply::error(
            "ERR GT, LT, and/or NX options at the same time are not compatible",
        ));
    }
    if options.incr && args.len() != 2 {
        return Err(Reply::error(
            "ERR INCR option supports a single increment-element pair",
        ));
    }
    let mut members = Vec::with_capacity(args.len() / 2);
    for pair in args.chunks_exact(2) {
        members.push((parse_score(&pair[0])?, pair[1].clone()));
    }
    collection(key, Zsets(SortedSet::Add(options, members)))
}

fn parse_rank(args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let score = args.len() == 3;
    if score && !args[2].eq_ignore_ascii_case(b"WITHSCORE") {
        return Err(syntax());
    }
    collection(
        args[0].clone(),
        Zsets(SortedSet::Rank {
            member: args[1].clone(),
            reverse,
            score,
        }),
    )
}

fn parse_random(args: Vec<Bytes>) -> Result<Command, Reply> {
    let count = args.get(1).map(|arg| integer(arg)).transpose()?;
    let scores = args.len() == 3;
    if scores && !args[2].eq_ignore_ascii_case(b"WITHSCORES") {
        return Err(syntax());
    }
    collection(args[0].clone(), Zsets(SortedSet::Random { count, scores }))
}

fn score_range(min: &[u8], max: &[u8]) -> Result<ValueRange, Reply> {
    let bound = |value: &[u8]| -> Result<Bound<f64>, Reply> {
        let exclusive = value.strip_prefix(b"(");
        let score = parse_score(exclusive.unwrap_or(value))
            .map_err(|_| Reply::error("ERR min or max is not a float"))?;
        Ok(if exclusive.is_some() {
            Bound::Excluded(score)
        } else {
            Bound::Included(score)
        })
    };
    Ok(ValueRange::Score(Bounds {
        min: bound(min)?,
        max: bound(max)?,
    }))
}

fn lex_range(min: &[u8], max: &[u8]) -> Result<ValueRange, Reply> {
    let bound = |value: &[u8]| -> Result<Bound<Bytes>, Reply> {
        Ok(match value {
            b"+" | b"-" => Bound::Unbounded,
            [b'[', member @ ..] => Bound::Included(Bytes::copy_from_slice(member)),
            [b'(', member @ ..] => Bound::Excluded(Bytes::copy_from_slice(member)),
            _ => return Err(Reply::error("ERR min or max not valid string range item")),
        })
    };
    let bounds = Bounds {
        min: bound(min)?,
        max: bound(max)?,
    };
    Ok(ValueRange::Lex(
        (min != b"+" && max != b"-").then_some(bounds),
    ))
}

fn parse_range(mut args: Vec<Bytes>, grammar: RangeSyntax, store: bool) -> Result<Command, Reply> {
    let dest = store.then(|| args.remove(0));
    let mut reverse = matches!(
        grammar,
        RangeSyntax::RankReverse | RangeSyntax::Score(true) | RangeSyntax::Lex(true)
    );
    let mut by_score = matches!(grammar, RangeSyntax::Score(_));
    let mut by_lex = matches!(grammar, RangeSyntax::Lex(_));
    let mut scores = false;
    let mut limit = None;
    let mut options = args[3..].iter();
    while let Some(option) = options.next() {
        if !store && option.eq_ignore_ascii_case(b"WITHSCORES") {
            scores = true;
        } else if matches!(grammar, RangeSyntax::Any) && option.eq_ignore_ascii_case(b"REV") {
            reverse = true;
        } else if matches!(grammar, RangeSyntax::Any)
            && !by_lex
            && option.eq_ignore_ascii_case(b"BYSCORE")
        {
            by_score = true;
        } else if matches!(grammar, RangeSyntax::Any)
            && !by_score
            && option.eq_ignore_ascii_case(b"BYLEX")
        {
            by_lex = true;
        } else if !matches!(grammar, RangeSyntax::RankReverse)
            && option.eq_ignore_ascii_case(b"LIMIT")
        {
            let offset = integer(options.next().ok_or_else(syntax)?)?;
            let count = integer(options.next().ok_or_else(syntax)?)?;
            limit = Some((offset, count));
        } else {
            return Err(syntax());
        }
    }
    if by_lex && scores {
        return Err(Reply::error(
            "ERR syntax error, WITHSCORES not supported in combination with BYLEX",
        ));
    }
    if limit.is_some() && !by_score && !by_lex {
        return Err(Reply::error(
            "ERR syntax error, LIMIT is only supported in combination with either BYSCORE or BYLEX",
        ));
    }
    let (offset, limit) = limit.unwrap_or((0, -1));
    let (min, max) = if reverse {
        (&args[2], &args[1])
    } else {
        (&args[1], &args[2])
    };
    let mode = if by_score {
        RangeMode::Value(score_range(min, max)?)
    } else if by_lex {
        RangeMode::Value(lex_range(min, max)?)
    } else {
        RangeMode::Rank(integer(&args[1])?, integer(&args[2])?)
    };
    let selection = Selection {
        mode,
        reverse,
        offset,
        limit,
    };
    let command = match dest {
        Some(dest) => SortedSet::RangeStore { dest, selection },
        None => SortedSet::Range(selection, scores),
    };
    collection(args[0].clone(), Zsets(command))
}

fn parse_pop(args: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let count = args.get(1).map(|arg| integer(arg)).transpose()?;
    collection(args[0].clone(), Zsets(SortedSet::Pop { reverse, count }))
}

fn parse_mpop(args: Vec<Bytes>) -> Result<Command, Reply> {
    let (keys, reverse, count) = mpop_args("zmpop", &args)?;
    collection(
        keys[0].clone(),
        Zsets(SortedSet::MultiPop {
            rest: keys[1..].to_vec(),
            reverse,
            count,
        }),
    )
}

fn blocking_pop(mut keys: Vec<Bytes>, reverse: bool) -> Result<Command, Reply> {
    let timeout = blocking::seconds(&keys.pop().unwrap())?;
    Blocking::parse(
        keys,
        timeout,
        BlockingOperation::SortedSetPop {
            reverse,
            count: None,
        },
    )
}

fn mpop_args<'a>(name: &str, args: &'a [Bytes]) -> Result<(&'a [Bytes], bool, i64), Reply> {
    let keys = input_count(name, &args[0], args.len() - 2)?;
    let (direction, options) = args[keys + 1..].split_first().ok_or_else(syntax)?;
    let reverse = if direction.eq_ignore_ascii_case(b"MAX") {
        true
    } else if direction.eq_ignore_ascii_case(b"MIN") {
        false
    } else {
        return Err(syntax());
    };
    let count = match options {
        [] => 1,
        [option, count] if option.eq_ignore_ascii_case(b"COUNT") => {
            let count = integer(count)?;
            if count <= 0 {
                return Err(Reply::error("ERR count should be greater than 0"));
            }
            count
        }
        _ => return Err(syntax()),
    };
    Ok((&args[1..=keys], reverse, count))
}

fn input_count(name: &str, arg: &[u8], available: usize) -> Result<usize, Reply> {
    let count = integer(arg)?;
    if count <= 0 {
        return Err(Reply::error(format!(
            "ERR at least 1 input key is needed for '{name}' command"
        )));
    }
    let count = count as usize;
    if count > available {
        return Err(syntax());
    }
    Ok(count)
}

fn parse_algebra(
    name: &str,
    mut args: Vec<Bytes>,
    operation: Operation,
    store: bool,
    cardinality: bool,
) -> Result<Command, Reply> {
    let dest = store.then(|| args.remove(0));
    let count = input_count(name, &args[0], args.len() - 1)?;
    let anchor = args[1].clone();
    let mut keys = args[1..=count]
        .iter()
        .cloned()
        .map(|key| (key, 1.0))
        .collect::<Vec<_>>();
    let mut args = args[count + 1..].iter();
    let mut agg = Aggregate::Sum;
    let mut scores = false;
    let mut limit = 0;
    while let Some(arg) = args.next() {
        if !store && !cardinality && arg.eq_ignore_ascii_case(b"WITHSCORES") {
            scores = true;
        } else if cardinality && arg.eq_ignore_ascii_case(b"LIMIT") {
            let n = integer(args.next().ok_or_else(syntax)?)?;
            if n < 0 {
                return Err(Reply::error("ERR LIMIT can't be negative"));
            }
            limit = n as u64;
        } else if !cardinality
            && operation != Operation::Difference
            && arg.eq_ignore_ascii_case(b"WEIGHTS")
        {
            for (_, weight) in &mut keys {
                *weight = parse_score(args.next().ok_or_else(syntax)?)
                    .map_err(|_| Reply::error("ERR weight value is not a float"))?;
            }
        } else if !cardinality
            && operation != Operation::Difference
            && arg.eq_ignore_ascii_case(b"AGGREGATE")
        {
            agg = match args
                .next()
                .ok_or_else(syntax)?
                .to_ascii_uppercase()
                .as_slice()
            {
                b"SUM" => Aggregate::Sum,
                b"MIN" => Aggregate::Min,
                b"MAX" => Aggregate::Max,
                _ => return Err(syntax()),
            };
        } else {
            return Err(syntax());
        }
    }
    let output = match dest {
        Some(dest) => AlgebraOutput::Store(dest),
        None if cardinality => AlgebraOutput::Cardinality(limit),
        None => AlgebraOutput::Members { scores },
    };
    collection(
        anchor,
        Zsets(SortedSet::Algebra(Algebra {
            keys,
            agg,
            operation,
            output,
        })),
    )
}

fn parse_geoadd(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let key = args.remove(0);
    let mut options = AddOptions::default();
    let prefix = args
        .iter()
        .take_while(|arg| {
            match arg.to_ascii_uppercase().as_slice() {
                b"NX" => options.nx = true,
                b"XX" => options.xx = true,
                b"CH" => options.ch = true,
                _ => return false,
            }
            true
        })
        .count();
    let args = &args[prefix..];
    if args.is_empty() || !args.len().is_multiple_of(3) || options.nx && options.xx {
        return Err(syntax());
    }
    let mut members = Vec::with_capacity(args.len() / 3);
    for triple in args.chunks_exact(3) {
        members.push((coordinates(&triple[0], &triple[1])?, triple[2].clone()));
    }
    collection(key, Zsets(SortedSet::Geo(Geo::Add(options, members))))
}

fn parse_positions(mut args: Vec<Bytes>, hash: bool) -> Result<Command, Reply> {
    let key = args.remove(0);
    collection(key, Zsets(SortedSet::Geo(Geo::Positions(args, hash))))
}

fn coordinates(longitude: &[u8], latitude: &[u8]) -> Result<Coordinates, Reply> {
    let longitude = parse_score(longitude)?;
    let latitude = parse_score(latitude)?;
    if longitude.abs() > 180.0 || latitude.abs() > LATITUDE_LIMIT {
        return Err(Reply::error(format!(
            "ERR invalid longitude,latitude pair {longitude:.6},{latitude:.6}"
        )));
    }
    Ok(Coordinates {
        longitude,
        latitude,
    })
}

fn meters_per_unit(unit: &[u8]) -> Result<f64, Reply> {
    match unit.to_ascii_lowercase().as_slice() {
        b"m" => Ok(1.0),
        b"km" => Ok(1000.0),
        b"ft" => Ok(0.3048),
        b"mi" => Ok(1609.34),
        _ => Err(Reply::error(
            "ERR unsupported unit provided. please use M, KM, FT, MI",
        )),
    }
}

fn radius(amount: &[u8], unit: &[u8]) -> Result<(Area, f64), Reply> {
    let amount = parse_score(amount).map_err(|_| Reply::error("ERR need numeric radius"))?;
    if amount < 0.0 {
        return Err(Reply::error("ERR radius cannot be negative"));
    }
    Ok((Area::Radius(amount), meters_per_unit(unit)?))
}

fn parse_geo_search(mut args: Vec<Bytes>, grammar: GeoSyntax) -> Result<Command, Reply> {
    let is_store = matches!(grammar, GeoSyntax::Store);
    let mut store = is_store.then(|| args.remove(0));
    let mut params = args[1..].iter();
    let (mut origin, mut shape) = match grammar {
        GeoSyntax::Radius { by_member, .. } => {
            let first = params.next().ok_or_else(syntax)?;
            let origin = if by_member {
                Origin::Member(first.clone())
            } else {
                Origin::Position(coordinates(first, params.next().ok_or_else(syntax)?)?)
            };
            (
                Some(origin),
                Some(radius(
                    params.next().ok_or_else(syntax)?,
                    params.next().ok_or_else(syntax)?,
                )?),
            )
        }
        _ => (None, None),
    };
    let mut descending = None;
    let mut count = None;
    let mut any = false;
    let mut with_distance = false;
    let mut with_hash = false;
    let mut with_coordinates = false;
    let mut store_distance = false;
    while let Some(option) = params.next() {
        match option.to_ascii_uppercase().as_slice() {
            b"ASC" => descending = Some(false),
            b"DESC" => descending = Some(true),
            b"COUNT" => {
                let n = integer(params.next().ok_or_else(syntax)?)?;
                if n <= 0 {
                    return Err(Reply::error("ERR COUNT must be > 0"));
                }
                count = Some(n as usize);
            }
            b"ANY" => any = true,
            b"WITHDIST" => with_distance = true,
            b"WITHHASH" => with_hash = true,
            b"WITHCOORD" => with_coordinates = true,
            b"STORE" | b"STOREDIST"
                if matches!(
                    grammar,
                    GeoSyntax::Radius {
                        read_only: false,
                        ..
                    }
                ) =>
            {
                store = Some(params.next().ok_or_else(syntax)?.clone());
                store_distance = option.eq_ignore_ascii_case(b"STOREDIST");
            }
            b"STOREDIST" if is_store => store_distance = true,
            b"FROMMEMBER"
                if !matches!(grammar, GeoSyntax::Radius { .. })
                    && !matches!(origin, Some(Origin::Position(_))) =>
            {
                origin = Some(Origin::Member(params.next().ok_or_else(syntax)?.clone()));
            }
            b"FROMLONLAT"
                if !matches!(grammar, GeoSyntax::Radius { .. })
                    && !matches!(origin, Some(Origin::Member(_))) =>
            {
                origin = Some(Origin::Position(coordinates(
                    params.next().ok_or_else(syntax)?,
                    params.next().ok_or_else(syntax)?,
                )?));
            }
            b"BYRADIUS"
                if !matches!(grammar, GeoSyntax::Radius { .. })
                    && !matches!(shape, Some((Area::Box { .. }, _))) =>
            {
                shape = Some(radius(
                    params.next().ok_or_else(syntax)?,
                    params.next().ok_or_else(syntax)?,
                )?);
            }
            b"BYBOX"
                if !matches!(grammar, GeoSyntax::Radius { .. })
                    && !matches!(shape, Some((Area::Radius(_), _))) =>
            {
                let width = parse_score(params.next().ok_or_else(syntax)?)
                    .map_err(|_| Reply::error("ERR need numeric width"))?;
                let height = parse_score(params.next().ok_or_else(syntax)?)
                    .map_err(|_| Reply::error("ERR need numeric height"))?;
                if width < 0.0 || height < 0.0 {
                    return Err(Reply::error("ERR height or width cannot be negative"));
                }
                shape = Some((
                    Area::Box { width, height },
                    meters_per_unit(params.next().ok_or_else(syntax)?)?,
                ));
            }
            _ => return Err(syntax()),
        }
    }
    if store.is_some() && (with_distance || with_hash || with_coordinates) {
        let name = if is_store {
            "GEOSEARCHSTORE"
        } else {
            "STORE option in GEORADIUS"
        };
        return Err(Reply::error(format!(
            "ERR {name} is not compatible with WITHDIST, WITHHASH and WITHCOORD options"
        )));
    }
    let name = if is_store {
        "geosearchstore"
    } else {
        "geosearch"
    };
    let origin = origin.ok_or_else(|| {
        Reply::error(format!(
            "ERR exactly one of FROMMEMBER or FROMLONLAT can be specified for {name}"
        ))
    })?;
    let (area, meters_per_unit) = shape.ok_or_else(|| {
        Reply::error(format!(
            "ERR exactly one of BYRADIUS and BYBOX can be specified for {name}"
        ))
    })?;
    if any && count.is_none() {
        return Err(Reply::error("ERR the ANY argument requires COUNT argument"));
    }
    collection(
        args[0].clone(),
        Zsets(SortedSet::Geo(Geo::Search(GeoSearch {
            origin,
            area,
            meters_per_unit,
            descending,
            count,
            any,
            with_distance,
            with_hash,
            with_coordinates,
            store,
            store_distance,
        }))),
    )
}
