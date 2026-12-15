use std::collections::{BTreeMap, BTreeSet};

use bytes::Bytes;

use super::{Command, DataCommand, MANY, Spec, arity, syntax};
use crate::command::strings::float;
use crate::resp::Reply;

pub(crate) const MAX_TIME: u64 = i64::MAX as u64;
pub(crate) type Labels = BTreeMap<Bytes, Bytes>;

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Policy {
    #[default]
    Block,
    First,
    Last,
    Min,
    Max,
    Sum,
}

impl Policy {
    pub(crate) const ALL: [Self; 6] = [
        Self::Block,
        Self::First,
        Self::Last,
        Self::Min,
        Self::Max,
        Self::Sum,
    ];

    pub(crate) fn name(self) -> &'static str {
        ["block", "first", "last", "min", "max", "sum"][self as usize]
    }
}

#[derive(Debug, Default)]
pub(crate) struct Settings {
    pub(crate) retention: Option<u64>,
    pub(crate) chunk: Option<u64>,
    pub(crate) compressed: Option<bool>,
    pub(crate) policy: Option<Policy>,
    pub(crate) labels: Option<Labels>,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Aggregate {
    Avg,
    Sum,
    Min,
    Max,
    Range,
    Count,
    First,
    Last,
    StdP,
    StdS,
    VarP,
    VarS,
}

impl Aggregate {
    pub(crate) const ALL: [Self; 12] = [
        Self::Avg,
        Self::Sum,
        Self::Min,
        Self::Max,
        Self::Range,
        Self::Count,
        Self::First,
        Self::Last,
        Self::StdP,
        Self::StdS,
        Self::VarP,
        Self::VarS,
    ];
    fn parse(raw: &[u8]) -> Option<Self> {
        [
            Self::Avg,
            Self::Sum,
            Self::Min,
            Self::Max,
            Self::Range,
            Self::Count,
            Self::First,
            Self::Last,
            Self::StdP,
            Self::StdS,
            Self::VarP,
            Self::VarS,
        ]
        .into_iter()
        .find(|kind| raw.eq_ignore_ascii_case(kind.name().as_bytes()))
    }

    pub(crate) fn name(self) -> &'static str {
        [
            "avg", "sum", "min", "max", "range", "count", "first", "last", "std.p", "std.s",
            "var.p", "var.s",
        ][self as usize]
    }
}

#[derive(Clone, Copy, Debug, Default)]
pub(crate) enum Stamp {
    #[default]
    Start,
    Mid,
    End,
}

#[derive(Debug)]
pub(crate) struct Range {
    pub(crate) from: u64,
    pub(crate) to: u64,
    pub(crate) reverse: bool,
    pub(crate) count: usize,
    pub(crate) timestamps: BTreeSet<u64>,
    pub(crate) values: Option<(f64, f64)>,
    pub(crate) aggregate: Option<(Aggregate, u64)>,
    pub(crate) align: u64,
    pub(crate) stamp: Stamp,
    pub(crate) empty: bool,
}

#[derive(Debug, Default)]
pub(crate) enum Selection {
    #[default]
    None,
    All,
    Selected(BTreeSet<Bytes>),
}

#[derive(Debug, Default)]
pub(crate) struct Filters {
    pub(crate) equals: BTreeMap<Bytes, Option<BTreeSet<Bytes>>>,
    pub(crate) excludes: BTreeMap<Bytes, BTreeSet<Bytes>>,
}

#[derive(Debug)]
pub(crate) enum Multi {
    Index(Filters),
    Get(Filters, Selection),
    Range(Filters, Selection, Range, Option<(Bytes, Aggregate)>),
}

#[derive(Debug)]
pub(crate) enum SeriesCommand {
    Create(Settings),
    Alter(Settings),
    Add {
        at: Option<u64>,
        value: f64,
        settings: Settings,
        duplicate: Option<Policy>,
        increment: bool,
    },
    Get,
    Info,
    Range(Range),
    Del(u64, u64),
}

#[derive(Debug)]
pub(crate) enum TimeSeriesCommand {
    Single(Bytes, SeriesCommand),
    AddMany(Vec<(Bytes, u64, f64)>),
    CreateRule {
        source: Bytes,
        target: Bytes,
        aggregate: Aggregate,
        width: u64,
        align: u64,
    },
    Multi(Multi),
}

use SeriesCommand::*;

pub(super) static SPECS: &[Spec] = &[
    spec!("ts.create", -2, MANY, 1, 1, true, |a| single(a, |a| {
        settings(a, Mode::Create).map(|options| Create(options.settings))
    })),
    spec!("ts.alter", -2, MANY, 1, 1, true, |a| single(a, |a| {
        settings(a, Mode::Alter).map(|options| Alter(options.settings))
    })),
    spec!("ts.add", -4, MANY, 1, 1, true, |a| single(a, |a| add(
        a,
        Mode::Add,
        false
    ))),
    spec!("ts.incrby", -3, MANY, 1, 1, true, |a| single(a, |a| add(
        a,
        Mode::Increment,
        false
    ))),
    spec!("ts.decrby", -3, MANY, 1, 1, true, |a| single(a, |a| add(
        a,
        Mode::Increment,
        true
    ))),
    spec!("ts.createrule", -6, MANY, 2, 1, true, create_rule),
    spec!("ts.madd", -4, MANY, -3, 1, true, many),
    spec!("ts.get", -2, MANY, 1, 1, false, |a| single(a, |a| {
        if a.iter().all(|item| item.eq_ignore_ascii_case(b"LATEST")) {
            Ok(Get)
        } else {
            Err(syntax())
        }
    })),
    spec!("ts.info", -2, MANY, 1, 1, false, |a| single(a, |_| Ok(
        Info
    ))),
    spec!("ts.del", -4, MANY, 1, 1, true, |a| single(a, |a| bounds(
        &a
    )
    .map(|(start, end)| Del(start, end)))),
    spec!("ts.range", -4, MANY, 1, 1, false, |a| single(a, |a| {
        parse_range(a, false)
    })),
    spec!("ts.revrange", -4, MANY, 1, 1, false, |a| single(a, |a| {
        parse_range(a, true)
    })),
    spec!("ts.queryindex", -2, MANY, 0, 0, false, |a| filters(&a)
        .map(|filter| multi(Multi::Index(filter)))),
    spec!("ts.mget", -3, MANY, 0, 0, false, |a| multi_query(a, None)),
    spec!("ts.mrange", -5, MANY, 0, 0, false, |a| multi_query(
        a,
        Some(false)
    )),
    spec!("ts.mrevrange", -5, MANY, 0, 0, false, |a| multi_query(
        a,
        Some(true)
    )),
];

fn command(parsed: TimeSeriesCommand) -> Command {
    Command::Data(DataCommand::TimeSeries(parsed))
}

fn single(
    mut args: Vec<Bytes>,
    parse: impl FnOnce(Vec<Bytes>) -> Result<SeriesCommand, Reply>,
) -> Result<Command, Reply> {
    let key = args.remove(0);
    Ok(command(TimeSeriesCommand::Single(key, parse(args)?)))
}

fn multi(query: Multi) -> Command {
    command(TimeSeriesCommand::Multi(query))
}

fn unsigned(value: &[u8]) -> Option<u64> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    std::str::from_utf8(value).ok()?.parse().ok()
}

fn timestamp(raw: &[u8]) -> Option<u64> {
    unsigned(raw).filter(|&value| value <= MAX_TIME)
}

fn invalid_timestamp() -> Reply {
    Reply::error("ERR invalid timestamp")
}
fn invalid_value() -> Reply {
    Reply::error("ERR invalid value")
}

fn number(raw: &[u8]) -> Result<f64, Reply> {
    float(raw)
        .ok()
        .filter(|value| value.is_finite())
        .ok_or_else(invalid_value)
}

#[derive(Clone, Copy, PartialEq)]
enum Mode {
    Create,
    Alter,
    Add,
    Increment,
}

#[derive(Default)]
struct Options {
    settings: Settings,
    at: Option<u64>,
    duplicate: Option<Policy>,
}

fn policy(raw: Option<Bytes>) -> Result<Policy, Reply> {
    Policy::ALL
        .into_iter()
        .find(|policy| {
            raw.as_ref()
                .is_some_and(|text| text.eq_ignore_ascii_case(policy.name().as_bytes()))
        })
        .ok_or_else(|| Reply::error("ERR Unknown DUPLICATE_POLICY"))
}

fn settings(args: Vec<Bytes>, mode: Mode) -> Result<Options, Reply> {
    let mut out = Options::default();
    let mut args = args.into_iter();
    while let Some(keyword) = args.next() {
        match keyword.to_ascii_uppercase().as_slice() {
            b"RETENTION" => {
                out.settings.retention = Some(
                    args.next()
                        .and_then(|arg| unsigned(&arg))
                        .ok_or_else(|| Reply::error("ERR Couldn't parse RETENTION"))?,
                );
            }
            b"CHUNK_SIZE" => {
                out.settings.chunk = Some(
                    args.next()
                        .and_then(|arg| timestamp(&arg))
                        .filter(|&size| size > 0)
                        .ok_or_else(|| Reply::error("ERR invalid CHUNK_SIZE"))?,
                );
            }
            b"ENCODING" if mode != Mode::Alter => {
                out.settings.compressed = Some(
                    match args.next().map(|arg| arg.to_ascii_uppercase()).as_deref() {
                        Some(b"COMPRESSED") => true,
                        Some(b"UNCOMPRESSED") => false,
                        _ => return Err(Reply::error("ERR unknown ENCODING parameter")),
                    },
                );
            }
            b"DUPLICATE_POLICY" => out.settings.policy = Some(policy(args.next())?),
            b"ON_DUPLICATE" if mode == Mode::Add => out.duplicate = Some(policy(args.next())?),
            b"TIMESTAMP" if mode == Mode::Increment => {
                out.at = Some(
                    args.next()
                        .and_then(|arg| timestamp(&arg))
                        .ok_or_else(invalid_timestamp)?,
                );
            }
            b"LABELS" => {
                let mut labels = Labels::new();
                while let Some(name) = args.next() {
                    let value = args.next().ok_or_else(syntax)?;
                    labels.insert(name, value);
                }
                out.settings.labels = Some(labels);
                break;
            }
            _ => return Err(syntax()),
        }
    }
    Ok(out)
}

fn add(mut args: Vec<Bytes>, mode: Mode, subtract: bool) -> Result<SeriesCommand, Reply> {
    let at = if mode == Mode::Add {
        let arg = args.remove(0);
        if arg == b"*"[..] {
            None
        } else {
            Some(timestamp(&arg).ok_or_else(invalid_timestamp)?)
        }
    } else {
        None
    };
    let value = number(&args.remove(0))?;
    let options = settings(args, mode)?;
    Ok(Add {
        at: at.or(options.at),
        value: if subtract { -value } else { value },
        settings: options.settings,
        duplicate: options.duplicate,
        increment: mode == Mode::Increment,
    })
}

fn create_rule(args: Vec<Bytes>) -> Result<Command, Reply> {
    let [source, target, keyword, aggregate, width, tail @ ..] = &args[..] else {
        return Err(arity("ts.createrule"));
    };
    if tail.len() > 1 {
        return Err(Reply::error(
            "ERR wrong number of arguments for 'TS.CREATERULE' command",
        ));
    }
    if !keyword.eq_ignore_ascii_case(b"AGGREGATION") {
        return Err(Reply::error("ERR AGGREGATION is required"));
    }
    let aggregate =
        Aggregate::parse(aggregate).ok_or_else(|| Reply::error("ERR Invalid aggregator type"))?;
    let width = timestamp(width).ok_or_else(|| Reply::error("ERR Couldn't parse AGGREGATION"))?;
    if width == 0 {
        return Err(Reply::error("ERR bucketDuration must be greater than zero"));
    }
    let align = tail
        .first()
        .map_or(Some(0), |n| timestamp(n))
        .ok_or_else(|| Reply::error("ERR unknown ALIGN parameter"))?;
    Ok(command(TimeSeriesCommand::CreateRule {
        source: source.clone(),
        target: target.clone(),
        aggregate,
        width,
        align,
    }))
}

fn many(args: Vec<Bytes>) -> Result<Command, Reply> {
    if !args.len().is_multiple_of(3) {
        return Err(arity("ts.madd"));
    }
    let samples = args
        .chunks_exact(3)
        .map(|chunk| {
            Ok((
                chunk[0].clone(),
                timestamp(&chunk[1]).ok_or_else(invalid_timestamp)?,
                number(&chunk[2])?,
            ))
        })
        .collect::<Result<_, Reply>>()?;
    Ok(command(TimeSeriesCommand::AddMany(samples)))
}

fn bounds(args: &[Bytes]) -> Result<(u64, u64), Reply> {
    let from = if args[0] == b"-"[..] {
        0
    } else {
        timestamp(&args[0]).ok_or_else(|| Reply::error("ERR wrong fromTimestamp"))?
    };
    let to = if args[1] == b"+"[..] {
        MAX_TIME
    } else {
        timestamp(&args[1]).ok_or_else(|| Reply::error("ERR wrong toTimestamp"))?
    };
    Ok((from, to))
}

fn parse_range(args: Vec<Bytes>, reverse: bool) -> Result<SeriesCommand, Reply> {
    let mut range = range_defaults(&args, reverse)?;
    let mut tail = args[2..].iter().peekable();
    while let Some(option) = tail.next() {
        range_option(&mut range, &args, option, &mut tail)?;
    }
    validate_range(&range, &args)?;
    Ok(Range(range))
}

fn range_defaults(args: &[Bytes], reverse: bool) -> Result<Range, Reply> {
    let (from, to) = bounds(args)?;
    Ok(Range {
        from,
        to,
        reverse,
        count: usize::MAX,
        timestamps: BTreeSet::new(),
        values: None,
        aggregate: None,
        align: 0,
        stamp: Stamp::Start,
        empty: false,
    })
}

type Args<'a> = std::iter::Peekable<std::slice::Iter<'a, Bytes>>;

fn range_option(
    range: &mut Range,
    endpoints: &[Bytes],
    option: &[u8],
    tail: &mut Args<'_>,
) -> Result<(), Reply> {
    match option.to_ascii_uppercase().as_slice() {
        b"LATEST" => {}
        b"COUNT" => {
            let count = tail
                .next()
                .and_then(|arg| unsigned(arg))
                .ok_or_else(|| Reply::error("ERR Couldn't parse COUNT"))?;
            if count == 0 {
                return Err(Reply::error("ERR Invalid COUNT value"));
            }
            range.count = count.try_into().unwrap_or(usize::MAX);
        }
        b"FILTER_BY_TS" => {
            range.timestamps.clear();
            while let Some(time) = tail.peek().and_then(|arg| timestamp(arg)) {
                range.timestamps.insert(time);
                tail.next();
            }
        }
        b"FILTER_BY_VALUE" => {
            let mut read = || {
                tail.next()
                    .and_then(|arg| float(arg).ok())
                    .filter(|v| !v.is_nan())
                    .ok_or_else(|| Reply::error("ERR Invalid min or max value"))
            };
            range.values = Some((read()?, read()?));
        }
        b"AGGREGATION" => {
            let kind = tail
                .next()
                .and_then(|arg| Aggregate::parse(arg))
                .ok_or_else(|| Reply::error("ERR Invalid aggregator type"))?;
            let duration = tail
                .next()
                .and_then(|arg| timestamp(arg))
                .ok_or_else(|| Reply::error("ERR Couldn't parse AGGREGATION"))?;
            if duration == 0 {
                return Err(Reply::error("ERR bucketDuration must be greater than zero"));
            }
            range.aggregate = Some((kind, duration));
        }
        b"ALIGN" => {
            range.align = match tail.next().map(Bytes::as_ref) {
                Some(b"-") if endpoints[0] != b"-"[..] => range.from,
                Some(b"+") if endpoints[1] != b"+"[..] => range.to,
                Some(b"-") => {
                    return Err(Reply::error(
                        "ERR start alignment can only be used with explicit start timestamp",
                    ));
                }
                Some(b"+") => {
                    return Err(Reply::error(
                        "ERR end alignment can only be used with explicit end timestamp",
                    ));
                }
                raw => raw
                    .and_then(timestamp)
                    .ok_or_else(|| Reply::error("ERR unknown ALIGN parameter"))?,
            }
        }
        b"BUCKETTIMESTAMP" => {
            if range.aggregate.is_none() {
                return Err(Reply::error(
                    "ERR BUCKETTIMESTAMP flag should be the 3rd or 4th flag after AGGREGATION flag",
                ));
            }
            range.stamp = match tail.next().map(|arg| arg.to_ascii_uppercase()).as_deref() {
                Some(b"START") => Stamp::Start,
                Some(b"MID") => Stamp::Mid,
                Some(b"END") => Stamp::End,
                _ => return Err(Reply::error("ERR unknown BUCKETTIMESTAMP parameter")),
            };
        }
        b"EMPTY" => {
            if range.aggregate.is_none() {
                return Err(Reply::error(
                    "ERR EMPTY flag should be the 3rd or 5th flag after AGGREGATION flag",
                ));
            }
            range.empty = true;
        }
        _ => return Err(syntax()),
    }
    Ok(())
}

fn validate_range(range: &Range, args: &[Bytes]) -> Result<(), Reply> {
    if range.aggregate.is_none() && args.iter().any(|arg| arg.eq_ignore_ascii_case(b"ALIGN")) {
        return Err(Reply::error(
            "ERR ALIGN parameter can only be used with AGGREGATION",
        ));
    }
    Ok(())
}

fn selector_or_range_option(raw: &[u8]) -> bool {
    matches!(
        raw.to_ascii_uppercase().as_slice(),
        b"WITHLABELS"
            | b"SELECTED_LABELS"
            | b"FILTER"
            | b"LATEST"
            | b"FILTER_BY_TS"
            | b"FILTER_BY_VALUE"
            | b"COUNT"
            | b"ALIGN"
            | b"AGGREGATION"
            | b"BUCKETTIMESTAMP"
            | b"EMPTY"
            | b"GROUPBY"
    )
}

fn multi_query(args: Vec<Bytes>, reverse: Option<bool>) -> Result<Command, Reply> {
    let mut range = reverse
        .map(|reverse| range_defaults(&args, reverse))
        .transpose()?;
    let mut tail = args[if range.is_some() { 2 } else { 0 }..]
        .iter()
        .peekable();
    let mut selection = Selection::None;
    let mut expressions = Vec::new();
    let mut group = None;
    while let Some(keyword) = tail.next() {
        match keyword.to_ascii_uppercase().as_slice() {
            b"WITHLABELS" => selection = Selection::All,
            b"SELECTED_LABELS" => {
                let mut names = BTreeSet::new();
                while tail.peek().is_some_and(|s| !selector_or_range_option(s)) {
                    names.insert(tail.next().unwrap().clone());
                }
                selection = Selection::Selected(names);
            }
            b"FILTER" => {
                while tail.peek().is_some_and(|s| !selector_or_range_option(s)) {
                    expressions.push(tail.next().unwrap().clone());
                }
            }
            b"GROUPBY" if range.is_some() => {
                let label = tail.next().ok_or_else(|| arity("ts.mrange"))?;
                if tail.next().map(Bytes::as_ref) != Some(b"REDUCE") {
                    return Err(arity("ts.mrange"));
                }
                let reducer = tail
                    .next()
                    .and_then(|arg| Aggregate::parse(arg))
                    .filter(|kind| !matches!(kind, Aggregate::First | Aggregate::Last))
                    .ok_or_else(|| Reply::error("ERR Invalid reducer type"))?;
                group = Some((label.clone(), reducer));
            }
            b"LATEST" => {}
            _ => range_option(
                range.as_mut().ok_or_else(syntax)?,
                &args,
                keyword,
                &mut tail,
            )?,
        }
    }
    let filter = filters(&expressions)?;
    Ok(multi(match range {
        Some(range) => {
            validate_range(&range, &args)?;
            Multi::Range(filter, selection, range, group)
        }
        None => Multi::Get(filter, selection),
    }))
}

fn trim(raw: &[u8]) -> &[u8] {
    raw.trim_ascii()
}

fn unquote(raw: &[u8]) -> &[u8] {
    match raw {
        [b'\'', inner @ .., b'\''] | [b'"', inner @ .., b'"'] => inner,
        _ => raw,
    }
}

fn filters(args: &[Bytes]) -> Result<Filters, Reply> {
    if args.len() > 32 || args.iter().map(Bytes::len).sum::<usize>() > 32 * 1024 {
        return Err(Reply::error("ERR Kvslate time-series work limit exceeded"));
    }
    let mut filters = Filters::default();
    let mut has_matcher = false;
    for expr in args.iter().filter(|value| !value.is_empty()) {
        let error = || Reply::error("ERR failed parsing labels");
        let index = expr.iter().position(|&b| b == b'=').ok_or_else(error)?;
        let key = &expr[..index];
        let negative = key.ends_with(b"!");
        let label =
            Bytes::copy_from_slice(trim(if negative { &key[..key.len() - 1] } else { key }));
        let argument = &expr[index + 1..];
        let values = match argument {
            [b'(', list @ .., b')'] => split_values(list),
            other => BTreeSet::from([Bytes::copy_from_slice(unquote(other))]),
        };
        if negative {
            filters.excludes.entry(label).or_default().extend(values);
        } else if argument.is_empty() {
            filters.equals.insert(label, None);
        } else {
            has_matcher = true;
            if let Some(existing) = filters
                .equals
                .entry(label)
                .or_insert_with(|| Some(BTreeSet::new()))
            {
                existing.extend(values);
            }
        }
    }
    if !has_matcher {
        return Err(Reply::error("ERR please provide at least one matcher"));
    }
    Ok(filters)
}

fn split_values(list: &[u8]) -> BTreeSet<Bytes> {
    let mut values = BTreeSet::new();
    let mut quote = None;
    let mut depth = 0usize;
    let mut start = 0;
    for (i, byte) in list.iter().copied().chain([b',']).enumerate() {
        match (quote, byte) {
            (Some(current), byte) if current == byte => quote = None,
            (None, b'\'' | b'"') => quote = Some(byte),
            (None, b'(') => depth += 1,
            (None, b')') => depth = depth.saturating_sub(1),
            (None, b',') if depth == 0 => {
                let value = trim(unquote(trim(&list[start..i])));
                if !value.is_empty() {
                    values.insert(Bytes::copy_from_slice(value));
                }
                start = i + 1;
            }
            _ => {}
        }
    }
    values
}
