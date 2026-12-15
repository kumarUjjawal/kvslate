use super::{Command, MANY, Spec, integer, syntax};
use crate::resp::Reply;
use crate::scan::Glob;
use bytes::Bytes;

pub(crate) enum ScanCommand {
    Scan(Scan),
    Keys(Glob),
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum CollectionKind {
    Hash,
    Set,
    SortedSet,
}

pub(crate) struct Scan {
    pub(crate) target: Option<(CollectionKind, Bytes)>,
    pub(crate) cursor: u64,
    pub(crate) hint: usize,
    pub(crate) pattern: Option<Glob>,
    pub(crate) kind: Option<Bytes>,
}

impl Scan {
    pub(crate) fn supports_exec(&self) -> bool {
        self.target
            .as_ref()
            .is_some_and(|(kind, _)| *kind != CollectionKind::Hash)
    }

    pub(crate) fn parse(
        mut args: Vec<Bytes>,
        collection: Option<CollectionKind>,
    ) -> Result<Self, Reply> {
        let target = collection.map(|kind| (kind, args.remove(0)));
        let cursor = args.remove(0);
        if cursor.is_empty() || !cursor.iter().all(u8::is_ascii_digit) {
            return Err(Reply::error("ERR invalid cursor"));
        }
        let cursor = std::str::from_utf8(&cursor)
            .unwrap()
            .parse()
            .map_err(|_| Reply::error("ERR invalid cursor"))?;
        let mut scan = Self {
            target,
            cursor,
            hint: 10,
            pattern: None,
            kind: None,
        };
        let mut options = args.into_iter();
        while let Some(option) = options.next() {
            let value = options.next().ok_or_else(syntax)?;
            if option.eq_ignore_ascii_case(b"COUNT") {
                let count = integer(&value)?;
                if count <= 0 {
                    return Err(syntax());
                }
                scan.hint = (count as u64).min(MAX_COUNT as u64) as usize;
            } else if option.eq_ignore_ascii_case(b"MATCH") {
                scan.pattern = Some(Glob::compile(&value)?);
            } else if collection.is_none() && option.eq_ignore_ascii_case(b"TYPE") {
                scan.kind = Some(value);
            } else {
                return Err(syntax());
            }
        }
        Ok(scan)
    }
}

pub(super) static SPECS: &[Spec] = &[
    spec!("scan", -2, MANY, 0, 0, false, |args| {
        Scan::parse(args, None).map(|scan| Command::Scan(ScanCommand::Scan(scan)))
    }),
    spec!("keys", 2, 1, 0, 0, false, |a| {
        Glob::compile(&a[0]).map(|glob| Command::Scan(ScanCommand::Keys(glob)))
    }),
    spec!("hscan", -3, MANY, 1, 1, false, |args| {
        Scan::parse(args, Some(CollectionKind::Hash))
            .map(|scan| Command::Scan(ScanCommand::Scan(scan)))
    }),
];

const MAX_COUNT: usize = 128;
