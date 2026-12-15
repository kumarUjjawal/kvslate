use super::{Command, DataCommand, MANY, Spec, syntax};
use crate::bloom::Options;
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum Bloom {
    Reserve(Options),
    Insert(Options, Vec<Bytes>, bool),
    Exists(Vec<Bytes>, bool),
    Card,
    Info(Info),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Info {
    All,
    Capacity,
    Size,
    Filters,
    Items,
    Expansion,
}

fn unsigned<T: std::str::FromStr>(arg: Option<Bytes>, message: &'static str) -> Result<T, Reply> {
    arg.filter(|arg| arg.iter().all(u8::is_ascii_digit))
        .and_then(|arg| std::str::from_utf8(&arg).ok()?.parse().ok())
        .ok_or_else(|| Reply::error(message))
}

fn error_rate(arg: Option<Bytes>) -> Result<f64, Reply> {
    let rate = arg
        .and_then(|arg| std::str::from_utf8(&arg).ok()?.parse::<f64>().ok())
        .ok_or_else(|| Reply::error("ERR Bad error rate"))?;
    if !(rate > 0.0 && rate < 1.0) {
        return Err(Reply::error("ERR error rate should be between 0 and 1"));
    }
    Ok(rate)
}

fn capacity(arg: Option<Bytes>) -> Result<u32, Reply> {
    let capacity = unsigned(arg, "ERR Bad capacity")?;
    if capacity == 0 {
        return Err(Reply::error("ERR capacity should be larger than 0"));
    }
    Ok(capacity)
}

fn parse_options(args: Vec<Bytes>, reserve: bool) -> Result<Command, Reply> {
    let mut args = args.into_iter();
    let key = args.next().unwrap();
    let mut options = Options::default();
    if reserve {
        options.error = error_rate(args.next())?;
        options.capacity = capacity(args.next())?;
    }

    let mut nonscaling = false;
    let mut expansion = false;
    let mut items = false;
    while let Some(arg) = args.next() {
        if arg.eq_ignore_ascii_case(b"EXPANSION") {
            expansion = true;
            options.expansion = unsigned(args.next(), "ERR Bad expansion")?;
            if options.expansion == 0 {
                return Err(Reply::error(
                    "ERR expansion should be greater or equal to 1",
                ));
            }
        } else if arg.eq_ignore_ascii_case(b"NONSCALING") {
            nonscaling = true;
            options.expansion = 0;
        } else if !reserve && arg.eq_ignore_ascii_case(b"CAPACITY") {
            options.capacity = capacity(args.next())?;
        } else if !reserve && arg.eq_ignore_ascii_case(b"ERROR") {
            options.error = error_rate(args.next())?;
        } else if !reserve && arg.eq_ignore_ascii_case(b"NOCREATE") {
            options.create = false;
        } else if !reserve && arg.eq_ignore_ascii_case(b"ITEMS") {
            items = true;
            break;
        } else {
            return Err(syntax());
        }
    }
    if nonscaling && expansion {
        return Err(Reply::error("ERR nonscaling filters cannot expand"));
    }
    if reserve {
        return command(key, Bloom::Reserve(options));
    }
    if !items {
        return Err(syntax());
    }
    let items: Vec<_> = args.collect();
    if items.is_empty() {
        return Err(Reply::error("ERR num of items should be greater than 0"));
    }
    command(key, Bloom::Insert(options, items, false))
}

fn info(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let field = match args.get(1) {
        None => Info::All,
        Some(arg) if arg.eq_ignore_ascii_case(b"CAPACITY") => Info::Capacity,
        Some(arg) if arg.eq_ignore_ascii_case(b"SIZE") => Info::Size,
        Some(arg) if arg.eq_ignore_ascii_case(b"FILTERS") => Info::Filters,
        Some(arg) if arg.eq_ignore_ascii_case(b"ITEMS") => Info::Items,
        Some(arg) if arg.eq_ignore_ascii_case(b"EXPANSION") => Info::Expansion,
        Some(_) => return Err(Reply::error("ERR Invalid info argument")),
    };
    command(args.remove(0), Bloom::Info(field))
}

fn command(key: Bytes, bloom: Bloom) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::Bloom(key, bloom)))
}

pub(super) static SPECS: &[Spec] = &[
    spec!("bf.reserve", -4, MANY, 1, 1, true, |args| parse_options(
        args, true
    )),
    spec!("bf.add", 3, 2, 1, 1, true, |mut args| {
        command(
            args.remove(0),
            Bloom::Insert(Options::default(), args, true),
        )
    }),
    spec!("bf.madd", -3, MANY, 1, 1, true, |mut args| {
        command(
            args.remove(0),
            Bloom::Insert(Options::default(), args, false),
        )
    }),
    spec!("bf.insert", -4, MANY, 1, 1, true, |args| parse_options(
        args, false
    )),
    spec!("bf.exists", 3, 2, 1, 1, false, |mut args| {
        command(args.remove(0), Bloom::Exists(args, true))
    }),
    spec!("bf.mexists", -3, MANY, 1, 1, false, |mut args| {
        command(args.remove(0), Bloom::Exists(args, false))
    }),
    spec!("bf.card", 2, 1, 1, 1, false, |mut args| {
        command(args.remove(0), Bloom::Card)
    }),
    spec!("bf.info", -2, 2, 1, 1, false, info),
];
