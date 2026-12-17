use super::keys::{Expiration, TimeUnit};
use super::{Command, DataCommand, MANY, Spec, arity, integer, pairs, syntax};
use crate::resp::Reply;
use bytes::Bytes;

#[derive(Debug)]
pub(crate) enum StringCommand {
    Get(Bytes),
    Strlen(Bytes),
    Set(Bytes, Bytes, SetOptions),
    SetNx(Bytes, Bytes),
    SetEx(Bytes, Bytes, Expiration, &'static str),
    GetSet(Bytes, Bytes),
    GetEx(Bytes, GetAction),
    Mget(Vec<Bytes>),
    Mset(Vec<(Bytes, Bytes)>),
    Add(Bytes, i64),
    Append(Bytes, Bytes),
    GetRange(Bytes, i64, i64),
    SetRange(Bytes, i64, Bytes),
    Lcs(Bytes, Bytes, LcsReply),
    MsetConditional(Vec<(Bytes, Bytes)>, SetOptions),
    Compare(Bytes, Bytes, CompareAction),
    Delex(Bytes, Option<StringCondition>),
    AddFloat(Bytes, f64),
    GetBit(Bytes, u32),
    SetBit(Bytes, u32, bool),
    BitCount(Bytes, BitRange),
    BitPos(Bytes, bool, BitRange),
    BitOp(BitOperation, Bytes, Vec<Bytes>),
    BitField(Bytes, Vec<FieldOperation>),
    PfAdd(Bytes, Vec<Bytes>),
    PfCount(Vec<Bytes>),
    PfMerge(Bytes, Vec<Bytes>),
}

#[derive(Debug)]
pub(crate) struct BitRange {
    pub(crate) start: i64,
    pub(crate) end: Option<i64>,
    pub(crate) bits: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum BitOperation {
    And,
    Or,
    Xor,
    Not,
}

#[derive(Debug)]
pub(crate) struct FieldOperation {
    pub(crate) signed: bool,
    pub(crate) width: u8,
    pub(crate) offset: u32,
    pub(crate) action: FieldAction,
    pub(crate) overflow: FieldOverflow,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum FieldAction {
    Get,
    Set(i64),
    Increment(i64),
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum FieldOverflow {
    Wrap,
    Saturate,
    Fail,
}

#[derive(Debug)]
pub(crate) enum CompareAction {
    Set(Bytes, Option<Expiration>),
    Delete,
}

#[derive(Debug)]
pub(crate) enum StringCondition {
    Value { expected: Bytes, equal: bool },
    Digest { expected: Bytes, equal: bool },
}

#[derive(Debug)]
pub(crate) enum LcsReply {
    Sequence,
    Length,
    Indices { with_length: bool, minimum: i64 },
}

#[derive(Debug)]
pub(crate) enum GetAction {
    Keep,
    Delete,
    Persist,
    Expire(TimeUnit, Bytes),
}

#[derive(Debug, Default, PartialEq)]
pub(crate) enum Existence {
    #[default]
    Any,
    Missing,
    Present,
}

#[derive(Debug, Default)]
pub(crate) struct SetOptions {
    pub(crate) existence: Existence,
    pub(crate) comparison: Option<StringCondition>,
    pub(crate) get: bool,
    pub(crate) keep_ttl: bool,
    pub(crate) expiry: Option<Expiration>,
}

pub(super) static SPECS: &[Spec] = &[
    spec!("get", 2, 1, 1, 1, false, |a| data(Get(a[0].clone()))),
    spec!("set", -3, MANY, 1, 1, true, parse_set),
    spec!("mget", -2, MANY, -1, 1, false, |a| data(Mget(a))),
    spec!("mset", -3, MANY, -1, 2, true, parse_mset),
    spec!("incr", 2, 1, 1, 1, true, |a| data(Add(a[0].clone(), 1))),
    spec!("incrby", 3, 2, 1, 1, true, |a| data(Add(
        a[0].clone(),
        integer(&a[1])?
    ))),
    spec!("decr", 2, 1, 1, 1, true, |a| data(Add(a[0].clone(), -1))),
    spec!("decrby", 3, 2, 1, 1, true, |a| {
        let delta = integer(&a[1])?
            .checked_neg()
            .ok_or_else(|| Reply::error("ERR decrement would overflow"))?;
        data(Add(a[0].clone(), delta))
    }),
    spec!("strlen", 2, 1, 1, 1, false, |a| data(Strlen(a[0].clone()))),
    spec!("setnx", 3, 2, 1, 1, true, |a| data(SetNx(
        a[0].clone(),
        a[1].clone()
    ))),
    spec!("setex", 4, 3, 1, 1, true, |a| parse_setex(
        a,
        TimeUnit::Seconds,
        "setex"
    )),
    spec!("psetex", 4, 3, 1, 1, true, |a| parse_setex(
        a,
        TimeUnit::Millis,
        "psetex"
    )),
    spec!("getset", 3, 2, 1, 1, true, |a| data(GetSet(
        a[0].clone(),
        a[1].clone()
    ))),
    spec!("getdel", 2, 1, 1, 1, true, |a| data(GetEx(
        a[0].clone(),
        GetAction::Delete
    ))),
    spec!("getex", -2, MANY, 1, 1, true, parse_getex),
    spec!("append", 3, 2, 1, 1, true, |a| data(Append(
        a[0].clone(),
        a[1].clone()
    ))),
    spec!("getrange", 4, 3, 1, 1, false, parse_getrange),
    spec!("substr", 4, 3, 1, 1, false, parse_getrange),
    spec!("setrange", 4, 3, 1, 1, true, |a| data(SetRange(
        a[0].clone(),
        integer(&a[1])?,
        a[2].clone()
    ))),
    spec!("lcs", -3, MANY, 2, 1, false, parse_lcs),
    spec!("msetnx", -3, MANY, -1, 2, true, |args| data(
        MsetConditional(
            pairs(args, "msetnx")?,
            SetOptions {
                existence: Existence::Missing,
                ..SetOptions::default()
            },
        )
    )),
    Spec {
        key_query: Some(msetex_keys),
        ..spec!("msetex", -4, MANY, 0, 0, true, parse_msetex)
    },
    spec!("cas", -4, MANY, 1, 1, true, parse_cas),
    spec!("cad", 3, 2, 1, 1, true, |a| data(Compare(
        a[0].clone(),
        a[1].clone(),
        CompareAction::Delete
    ))),
    spec!("delex", -2, MANY, 1, 1, true, parse_delex),
    spec!("incrbyfloat", 3, 2, 1, 1, true, |a| data(AddFloat(
        a[0].clone(),
        float(&a[1])?
    ))),
    spec!("getbit", 3, 2, 1, 1, false, |a| data(GetBit(
        a[0].clone(),
        bit_offset(&a[1], 1, false)?
    ))),
    spec!("setbit", 4, 3, 1, 1, true, parse_setbit),
    spec!("bitcount", -2, MANY, 1, 1, false, |a| {
        if a.len() == 2 {
            return Err(syntax());
        }
        data(BitCount(a[0].clone(), bit_range(&a[1..])?))
    }),
    spec!("bitpos", -3, MANY, 1, 1, false, |a| {
        let bit = integer(&a[1])?;
        if !(0..=1).contains(&bit) {
            return Err(Reply::error("ERR The bit argument must be 1 or 0."));
        }
        data(BitPos(a[0].clone(), bit != 0, bit_range(&a[2..])?))
    }),
    Spec {
        first_key: 2,
        ..spec!("bitop", -4, MANY, -1, 1, true, parse_bitop)
    },
    spec!("bitfield", -2, MANY, 1, 1, true, |a| parse_bitfield(
        a, false
    )),
    spec!("bitfield_ro", -2, MANY, 1, 1, false, |a| parse_bitfield(
        a, true
    )),
    spec!("pfadd", -2, MANY, 1, 1, true, |mut a| {
        let key = a.remove(0);
        data(PfAdd(key, a))
    }),
    spec!("pfcount", -2, MANY, -1, 1, false, |a| data(PfCount(a))),
    spec!("pfmerge", -2, MANY, -1, 1, true, |mut a| {
        let destination = a.remove(0);
        data(PfMerge(destination, a))
    }),
];

use StringCommand::*;

fn data(command: StringCommand) -> Result<Command, Reply> {
    Ok(Command::Data(DataCommand::String(command)))
}

fn time_unit(option: &[u8]) -> Option<TimeUnit> {
    [
        (b"EX".as_slice(), TimeUnit::Seconds),
        (b"PX", TimeUnit::Millis),
        (b"EXAT", TimeUnit::UnixSeconds),
        (b"PXAT", TimeUnit::UnixMillis),
    ]
    .into_iter()
    .find_map(|(name, unit)| option.eq_ignore_ascii_case(name).then_some(unit))
}

fn parse_set(args: Vec<Bytes>) -> Result<Command, Reply> {
    let options = parse_set_options(&args[2..], true)?;
    data(Set(args[0].clone(), args[1].clone(), options))
}

fn parse_set_options(args: &[Bytes], allow_get: bool) -> Result<SetOptions, Reply> {
    let mut options = SetOptions::default();
    let mut expiration = None;
    let mut comparison_flag: Option<&Bytes> = None;
    let mut flags = args.iter();
    while let Some(flag) = flags.next() {
        if flag.eq_ignore_ascii_case(b"NX")
            && options.existence != Existence::Present
            && options.comparison.is_none()
        {
            options.existence = Existence::Missing;
        } else if flag.eq_ignore_ascii_case(b"XX")
            && options.existence != Existence::Missing
            && options.comparison.is_none()
        {
            options.existence = Existence::Present;
        } else if allow_get && let Some((digest, equal)) = comparison_kind(flag) {
            if options.existence != Existence::Any
                || comparison_flag.is_some_and(|previous| !flag.eq_ignore_ascii_case(previous))
            {
                return Err(syntax());
            }
            let expected = flags
                .next()
                .ok_or_else(|| Reply::error("ERR no more item to parse"))?;
            options.comparison = Some(comparison(expected, digest, equal)?);
            comparison_flag = Some(flag);
        } else if allow_get && flag.eq_ignore_ascii_case(b"GET") {
            options.get = true;
        } else if flag.eq_ignore_ascii_case(b"KEEPTTL") && expiration.is_none() {
            options.keep_ttl = true;
        } else if let Some(unit) = time_unit(flag).filter(|unit| {
            !options.keep_ttl && expiration.is_none_or(|(previous, _)| *unit == previous)
        }) {
            let value = flags.next().ok_or_else(syntax)?;
            if !allow_get && integer(value)? <= 0 {
                return Err(Reply::error("ERR out of numeric range"));
            }
            expiration = Some((unit, value));
        } else {
            return Err(syntax());
        }
    }
    if let Some((unit, value)) = expiration {
        options.expiry = Some(Expiration {
            unit,
            value: integer(value)?,
        });
    }
    Ok(options)
}

fn parse_mset(args: Vec<Bytes>) -> Result<Command, Reply> {
    data(Mset(pairs(args, "mset")?))
}

fn parse_setex(args: Vec<Bytes>, unit: TimeUnit, name: &'static str) -> Result<Command, Reply> {
    let expiry = Expiration {
        unit,
        value: integer(&args[1])?,
    };
    data(SetEx(args[0].clone(), args[2].clone(), expiry, name))
}

fn parse_getex(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut action = GetAction::Keep;
    let mut options = args[1..].iter();
    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"PERSIST")
            && matches!(action, GetAction::Keep | GetAction::Persist)
        {
            action = GetAction::Persist;
        } else if let Some(unit) = time_unit(option).filter(|unit| {
            matches!(action, GetAction::Keep)
                || matches!(action, GetAction::Expire(previous, _) if previous == *unit)
        }) {
            action = GetAction::Expire(unit, options.next().ok_or_else(syntax)?.clone());
        } else {
            return Err(syntax());
        }
    }
    data(GetEx(args[0].clone(), action))
}

fn parse_getrange(args: Vec<Bytes>) -> Result<Command, Reply> {
    data(GetRange(
        args[0].clone(),
        integer(&args[1])?,
        integer(&args[2])?,
    ))
}

fn parse_lcs(args: Vec<Bytes>) -> Result<Command, Reply> {
    let mut length = false;
    let mut indices = false;
    let mut with_length = false;
    let mut minimum = 0;
    let mut options = args[2..].iter();
    while let Some(option) = options.next() {
        if option.eq_ignore_ascii_case(b"LEN") {
            length = true;
        } else if option.eq_ignore_ascii_case(b"IDX") {
            indices = true;
        } else if option.eq_ignore_ascii_case(b"WITHMATCHLEN") {
            with_length = true;
        } else if option.eq_ignore_ascii_case(b"MINMATCHLEN") {
            minimum = integer(options.next().ok_or_else(syntax)?)?.max(0);
        } else {
            return Err(syntax());
        }
    }
    let mode = match (length, indices) {
        (false, false) => LcsReply::Sequence,
        (true, false) => LcsReply::Length,
        (false, true) => LcsReply::Indices {
            with_length,
            minimum,
        },
        (true, true) => {
            return Err(Reply::error(
                "ERR If you want both the length and indexes, please just use IDX.",
            ));
        }
    };
    data(Lcs(args[0].clone(), args[1].clone(), mode))
}

fn msetex_key_end(args: &[Bytes]) -> Result<usize, Reply> {
    let count = integer(&args[0])?;
    if count <= 0 {
        return Err(Reply::error("ERR value is out of range, must be positive"));
    }
    usize::try_from(count)
        .ok()
        .and_then(|n| n.checked_mul(2)?.checked_add(1))
        .filter(|&stop| stop <= args.len())
        .ok_or_else(|| arity("msetex"))
}

fn msetex_keys(_spec: &Spec, args: &[Bytes]) -> Reply {
    match msetex_key_end(args) {
        Ok(stop) => Reply::Array(
            args[1..stop]
                .iter()
                .step_by(2)
                .cloned()
                .map(Reply::bulk)
                .collect(),
        ),
        Err(reply) => reply,
    }
}

fn parse_msetex(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let stop = msetex_key_end(&args)?;
    let options = parse_set_options(&args[stop..], false)?;
    args.truncate(stop);
    args.remove(0);
    data(MsetConditional(pairs(args, "msetex")?, options))
}

fn parse_cas(args: Vec<Bytes>) -> Result<Command, Reply> {
    let options = parse_set_options(&args[3..], false)?;
    if options.existence != Existence::Any || options.keep_ttl {
        return Err(syntax());
    }
    data(Compare(
        args[0].clone(),
        args[1].clone(),
        CompareAction::Set(args[2].clone(), options.expiry),
    ))
}

fn parse_delex(args: Vec<Bytes>) -> Result<Command, Reply> {
    let condition = match &args[1..] {
        [] => None,
        [flag, value] => {
            let (digest, equal) = comparison_kind(flag).ok_or_else(syntax)?;
            Some(comparison(value, digest, equal)?)
        }
        _ => return Err(syntax()),
    };
    data(Delex(args[0].clone(), condition))
}

fn comparison_kind(flag: &[u8]) -> Option<(bool, bool)> {
    [
        (b"IFEQ".as_slice(), false, true),
        (b"IFNE", false, false),
        (b"IFDEQ", true, true),
        (b"IFDNE", true, false),
    ]
    .into_iter()
    .find_map(|(name, digest, equal)| flag.eq_ignore_ascii_case(name).then_some((digest, equal)))
}

fn comparison(expected: &Bytes, digest: bool, equal: bool) -> Result<StringCondition, Reply> {
    let expected = expected.clone();
    if digest {
        if expected.len() != 16 {
            return Err(Reply::error(
                "ERR ERR digest must be exactly 16 hexadecimal characters",
            ));
        }
        Ok(StringCondition::Digest { expected, equal })
    } else {
        Ok(StringCondition::Value { expected, equal })
    }
}

pub(crate) fn float(bytes: &[u8]) -> Result<f64, Reply> {
    let invalid = || Reply::error("ERR value is not a valid float");
    let text = std::str::from_utf8(bytes).map_err(|_| invalid())?;
    let value = text.parse::<f64>().map_err(|_| invalid())?;
    if value.is_infinite()
        && !text
            .as_bytes()
            .iter()
            .any(|byte| byte.eq_ignore_ascii_case(&b'i'))
    {
        return Err(invalid());
    }
    // A nonzero decimal significand rounded to zero is outside binary64's range.
    if value == 0.0
        && text
            .split(['e', 'E'])
            .next()
            .is_some_and(|mantissa| mantissa.bytes().any(|byte| matches!(byte, b'1'..=b'9')))
    {
        return Err(invalid());
    }
    Ok(value)
}

fn bit_offset(bytes: &[u8], width: u8, field: bool) -> Result<u32, Reply> {
    let (bytes, scale) = if let Some(index) = field.then(|| bytes.strip_prefix(b"#")).flatten() {
        (index, i64::from(width))
    } else {
        (bytes, 1)
    };
    integer(bytes)
        .ok()
        .and_then(|offset| offset.checked_mul(scale))
        .and_then(|offset| u32::try_from(offset).ok())
        .ok_or_else(|| Reply::error("ERR bit offset is not an integer or out of range"))
}

fn parse_setbit(args: Vec<Bytes>) -> Result<Command, Reply> {
    let offset = bit_offset(&args[1], 1, false)?;
    let bit = match args[2].as_ref() {
        b"0" => false,
        b"1" => true,
        _ => return Err(Reply::error("ERR bit is not an integer or out of range")),
    };
    data(SetBit(args[0].clone(), offset, bit))
}

fn bit_range(args: &[Bytes]) -> Result<BitRange, Reply> {
    let bits = match args.get(2) {
        None => false,
        Some(unit) if unit.eq_ignore_ascii_case(b"BYTE") => false,
        Some(unit) if unit.eq_ignore_ascii_case(b"BIT") => true,
        Some(_) => return Err(syntax()),
    };
    if args.len() > 3 {
        return Err(syntax());
    }
    Ok(BitRange {
        start: args
            .first()
            .map(|arg| integer(arg))
            .transpose()?
            .unwrap_or(0),
        end: args.get(1).map(|arg| integer(arg)).transpose()?,
        bits,
    })
}

fn parse_bitop(mut args: Vec<Bytes>) -> Result<Command, Reply> {
    let operator = args.remove(0);
    let operation = [
        (b"AND".as_slice(), BitOperation::And),
        (b"OR", BitOperation::Or),
        (b"XOR", BitOperation::Xor),
        (b"NOT", BitOperation::Not),
    ]
    .into_iter()
    .find_map(|(name, operation)| operator.eq_ignore_ascii_case(name).then_some(operation))
    .ok_or_else(syntax)?;
    if matches!(operation, BitOperation::Not) && args.len() != 2 {
        return Err(Reply::error(
            "ERR BITOP NOT must be called with a single source key.",
        ));
    }
    let destination = args.remove(0);
    data(BitOp(operation, destination, args))
}

fn parse_bitfield(mut args: Vec<Bytes>, readonly: bool) -> Result<Command, Reply> {
    let key = args.remove(0);
    let mut overflow = FieldOverflow::Wrap;
    let mut fields = Vec::new();
    let mut args = args.iter();
    while let Some(operation) = args.next() {
        if operation.eq_ignore_ascii_case(b"OVERFLOW") {
            let mode = args.next().ok_or_else(syntax)?;
            overflow = if mode.eq_ignore_ascii_case(b"WRAP") {
                FieldOverflow::Wrap
            } else if mode.eq_ignore_ascii_case(b"SAT") {
                FieldOverflow::Saturate
            } else if mode.eq_ignore_ascii_case(b"FAIL") {
                FieldOverflow::Fail
            } else {
                return Err(Reply::error("ERR Invalid OVERFLOW type specified"));
            };
            continue;
        }

        let get = operation.eq_ignore_ascii_case(b"GET");
        let set = operation.eq_ignore_ascii_case(b"SET");
        if !get && !set && !operation.eq_ignore_ascii_case(b"INCRBY") {
            return Err(syntax());
        }
        let kind = args.next().ok_or_else(syntax)?;
        let offset = args.next().ok_or_else(syntax)?;
        let operand = if get {
            None
        } else {
            Some(args.next().ok_or_else(syntax)?)
        };
        let (signed, width) = bitfield_type(kind)?;
        let offset = bit_offset(offset, width, true)?;
        let action = match operand {
            None => FieldAction::Get,
            Some(value) if set => FieldAction::Set(integer(value)?),
            Some(value) => FieldAction::Increment(integer(value)?),
        };
        fields.push(FieldOperation {
            signed,
            width,
            offset,
            action,
            overflow,
        });
    }
    if readonly
        && fields
            .iter()
            .any(|field| !matches!(field.action, FieldAction::Get))
    {
        return Err(Reply::error(
            "ERR BITFIELD_RO only supports the GET subcommand",
        ));
    }
    data(BitField(key, fields))
}

fn bitfield_type(kind: &[u8]) -> Result<(bool, u8), Reply> {
    let error = || {
        Reply::error(
            "ERR Invalid bitfield type. Use something like i16 u8. Note that u64 is not supported but i64 is.",
        )
    };
    let signed = match kind.first() {
        Some(b'i') => true,
        Some(b'u') => false,
        _ => return Err(error()),
    };
    let width = integer(&kind[1..]).map_err(|_| error())?;
    if !(1..=63 + i64::from(signed)).contains(&width) {
        return Err(error());
    }
    Ok((signed, width as u8))
}
