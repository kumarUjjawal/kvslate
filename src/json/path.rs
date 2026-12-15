use serde_json::Value;

use super::{JsonResult, Work, invalid};

const MAX_PATH: usize = 4096;
const MAX_STEPS: usize = 64;

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
pub(super) enum Part {
    Key(String),
    Index(usize),
}

pub(super) type Location = Vec<Part>;

#[derive(Debug)]
enum Selector {
    Key(String),
    Index(i64),
    Wildcard,
    Slice(Option<i64>, Option<i64>, i64),
    Filter(Predicate),
}

#[derive(Debug)]
struct Predicate {
    path: Vec<Step>,
    comparison: Option<(Comparison, Value)>,
}

#[derive(Debug)]
enum Comparison {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

#[derive(Debug)]
struct Step {
    recursive: bool,
    selectors: Vec<Selector>,
}

pub(super) struct Path(Vec<Step>);

impl Path {
    pub(super) fn parse(bytes: &[u8]) -> JsonResult<Self> {
        if bytes.len() > MAX_PATH {
            return Err(super::limit());
        }
        let text = std::str::from_utf8(bytes).map_err(|_| invalid("Invalid UTF-8 in JSONPath"))?;
        let Some(text) = text.strip_prefix('$') else {
            return Err(invalid(if text.starts_with(['.', '[']) {
                "Expected '$' or function expression at line 1 and column 1".to_owned()
            } else {
                format!("Syntax error at line 1 and column {}", text.len() + 1)
            }));
        };
        parser(text, bytes.len()).map(Self)
    }

    pub(super) fn select<'a>(
        &self,
        value: &'a Value,
        work: &mut Work,
    ) -> JsonResult<Vec<(Location, &'a Value)>> {
        let mut found = Vec::new();
        walk(value, &self.0, &mut Location::new(), work, &mut found)?;
        Ok(found)
    }

    pub(super) fn insertion(&self) -> Option<Vec<Insertion<'_>>> {
        self.0
            .iter()
            .map(|step| match step.selectors.as_slice() {
                [Selector::Key(key)] if !step.recursive => Some(Insertion::Key(key)),
                [Selector::Index(index)] if !step.recursive => Some(Insertion::Index(*index)),
                _ => None,
            })
            .collect()
    }
}

pub(super) enum Insertion<'a> {
    Key(&'a str),
    Index(i64),
}

fn parser(mut rest: &str, size: usize) -> JsonResult<Vec<Step>> {
    let mut steps = Vec::new();
    while !rest.is_empty() {
        if steps.len() == MAX_STEPS {
            return Err(super::limit());
        }
        let bad = |tail: &str| {
            invalid(format!(
                "Syntax error at line 1 and column {}",
                size.saturating_sub(tail.len()) + 1
            ))
        };
        let recursive = rest.starts_with("..");
        if let Some(part) = rest.strip_prefix("..") {
            rest = part;
        } else if let Some(part) = rest.strip_prefix('.') {
            rest = part;
            if rest.starts_with('[') {
                return Err(bad(rest));
            }
        } else if !rest.starts_with('[') {
            return Err(bad(rest));
        }
        let selectors = if let Some(part) = rest.strip_prefix('[') {
            let mut tail = part.trim_start();
            let mut selectors = Vec::new();
            loop {
                let (selector, remaining) = if matches!(tail.as_bytes().first(), Some(b'\'' | b'"'))
                {
                    let (key, end) = quoted(tail).ok_or_else(|| bad(tail))?;
                    (Selector::Key(key), end)
                } else if let Some(expr) = tail.strip_prefix("?(") {
                    let (expression, end) = filter_body(expr).ok_or_else(|| bad(tail))?;
                    (
                        Selector::Filter(predicate(expression).map_err(|_| bad(tail))?),
                        end,
                    )
                } else {
                    let end = tail.find([',', ']']).ok_or_else(|| bad(""))?;
                    let token = tail[..end].trim();
                    let selector = if token == "*" {
                        Selector::Wildcard
                    } else if token.contains(':') {
                        slice(token).ok_or_else(|| bad(tail))?
                    } else {
                        Selector::Index(token.parse().map_err(|_| bad(tail))?)
                    };
                    (selector, &tail[end..])
                };
                selectors.push(selector);
                if selectors.len() > MAX_STEPS {
                    return Err(super::limit());
                }
                let remaining = remaining.trim_start();
                if let Some(end) = remaining.strip_prefix(']') {
                    rest = end;
                    break;
                }
                tail = remaining
                    .strip_prefix(',')
                    .ok_or_else(|| bad(remaining))?
                    .trim_start();
            }
            selectors
        } else {
            let end = rest.find(['.', '[']).unwrap_or(rest.len());
            let token = &rest[..end];
            if token.is_empty()
                || token.chars().any(|c| {
                    c.is_whitespace() || matches!(c, ']' | ')' | '(' | '$' | ',' | '\'' | '"')
                })
            {
                return Err(bad(rest));
            }
            rest = &rest[end..];
            vec![if token == "*" {
                Selector::Wildcard
            } else {
                Selector::Key(token.to_owned())
            }]
        };
        steps.push(Step {
            recursive,
            selectors,
        });
    }
    Ok(steps)
}

fn quoted(input: &str) -> Option<(String, &str)> {
    let quote = input.as_bytes()[0];
    let mut encoded = String::from("\"");
    let mut start = 1;
    let mut chars = input[1..].char_indices();
    while let Some((offset, ch)) = chars.next() {
        let index = offset + 1;
        if ch as u32 == u32::from(quote) {
            encoded.push_str(&input[start..index]);
            encoded.push('"');
            return Some((serde_json::from_str(&encoded).ok()?, &input[index + 1..]));
        }
        if ch == '\\' {
            let (next, escaped) = chars.next()?;
            if quote == b'\'' && escaped == '\'' {
                encoded.push_str(&input[start..index]);
                encoded.push('\'');
                start = next + 2;
            }
        } else if quote == b'\'' && ch == '"' {
            encoded.push_str(&input[start..index]);
            encoded.push_str("\\\"");
            start = index + 1;
        }
    }
    None
}

fn slice(token: &str) -> Option<Selector> {
    fn bound(text: &str) -> Option<Option<i64>> {
        if text.trim().is_empty() {
            Some(None)
        } else {
            text.trim().parse().ok().map(Some)
        }
    }
    let mut bounds = token.split(':');
    let from = bound(bounds.next()?)?;
    let to = bound(bounds.next()?)?;
    let stride = bounds.next().map_or(Some(None), bound)?.unwrap_or(1);
    (stride != 0 && bounds.next().is_none()).then_some(Selector::Slice(from, to, stride))
}

fn filter_body(text: &str) -> Option<(&str, &str)> {
    let mut tail = text;
    while let Some(index) = tail.find(['\'', '"', '(', ')']) {
        tail = &tail[index..];
        match tail.as_bytes()[0] {
            b')' => return Some((&text[..text.len() - tail.len()], &tail[1..])),
            b'(' => return None,
            _ => tail = quoted(tail)?.1,
        }
    }
    None
}

fn predicate(text: &str) -> JsonResult<Predicate> {
    let text = text.trim();
    let path = text
        .strip_prefix('@')
        .ok_or_else(|| invalid("Expected relative filter path"))?;
    let operators = [
        ("==", Comparison::Eq),
        ("!=", Comparison::Ne),
        ("<=", Comparison::Le),
        (">=", Comparison::Ge),
        ("<", Comparison::Lt),
        (">", Comparison::Gt),
    ];
    let mut rest = path;
    let mut split = path.len();
    while let Some(index) = rest.find(['\'', '"', '=', '!', '<', '>']) {
        let tail = &rest[index..];
        if tail.starts_with(['\'', '"']) {
            let (_, next) = quoted(tail).ok_or_else(|| invalid("Invalid filter string"))?;
            rest = next;
        } else {
            split = path.len() - tail.len();
            break;
        }
    }
    let comparison = if split == path.len() {
        None
    } else {
        let (suffix, comparison) = operators
            .into_iter()
            .find_map(|(op, cmp)| path[split..].strip_prefix(op).map(|suffix| (suffix, cmp)))
            .ok_or_else(|| invalid("Invalid filter comparison"))?;
        let suffix = suffix.trim();
        let value = if suffix.starts_with('\'') {
            let (value, rest) = quoted(suffix).ok_or_else(|| invalid("Invalid filter string"))?;
            if !rest.is_empty() {
                return Err(invalid("Invalid filter string"));
            }
            Value::String(value)
        } else {
            serde_json::from_str::<Value>(suffix).map_err(|_| invalid("Invalid filter value"))?
        };
        if value.is_object() || value.is_array() {
            return Err(invalid("Filter comparison requires a scalar"));
        }
        Some((comparison, value))
    };
    let steps = parser(path[..split].trim_end(), split + 1)?;
    if steps.iter().any(|s| {
        s.recursive
            || !matches!(
                s.selectors.as_slice(),
                [Selector::Key(_) | Selector::Index(_)]
            )
    }) {
        return Err(invalid("Filter requires a concrete relative path"));
    }
    Ok(Predicate {
        path: steps,
        comparison,
    })
}

impl Predicate {
    fn matches(&self, value: &Value, work: &mut Work) -> JsonResult<bool> {
        let mut value = value;
        for step in &self.path {
            work.visit()?;
            let child = match &step.selectors[0] {
                Selector::Key(key) => value.get(key),
                Selector::Index(i) => value
                    .as_array()
                    .and_then(|a| index(*i, a.len()).and_then(|i| a.get(i))),
                _ => unreachable!(),
            };
            let Some(child) = child else { return Ok(false) };
            value = child;
        }
        let Some((operation, right)) = &self.comparison else {
            return Ok(true);
        };
        let order = super::compare_scalars(value, right, work)?;
        Ok(match operation {
            Comparison::Eq => order.is_some_and(|order| order.is_eq()),
            Comparison::Ne => order.is_none_or(|order| order.is_ne()),
            Comparison::Lt => order.is_some_and(|order| order.is_lt()),
            Comparison::Le => order.is_some_and(|order| order.is_le()),
            Comparison::Gt => order.is_some_and(|order| order.is_gt()),
            Comparison::Ge => order.is_some_and(|order| order.is_ge()),
        })
    }
}

pub(super) fn index(index: i64, len: usize) -> Option<usize> {
    let len = len as i64;
    let index = if index < 0 { len + index } else { index };
    (0..len).contains(&index).then_some(index as usize)
}

fn walk<'a>(
    value: &'a Value,
    steps: &[Step],
    location: &mut Location,
    work: &mut Work,
    out: &mut Vec<(Location, &'a Value)>,
) -> JsonResult<()> {
    work.visit()?;
    let Some((step, tail)) = steps.split_first() else {
        let footprint = location
            .iter()
            .map(|part| match part {
                Part::Key(key) => key.len() + std::mem::size_of::<Part>(),
                Part::Index(_) => std::mem::size_of::<Part>(),
            })
            .sum();
        work.allocate(footprint)?;
        out.push((location.clone(), value));
        return Ok(());
    };
    for selector in &step.selectors {
        work.visit()?;
        let mut child = |part, child, work: &mut Work| {
            location.push(part);
            let result = walk(child, tail, location, work, out);
            location.pop();
            result
        };
        match selector {
            Selector::Key(key) => {
                if let Some(value) = value.get(key) {
                    child(Part::Key(key.clone()), value, work)?;
                }
            }
            Selector::Index(i) => {
                if let Some(array) = value.as_array()
                    && let Some(i) = index(*i, array.len())
                {
                    child(Part::Index(i), &array[i], work)?;
                }
            }
            Selector::Wildcard | Selector::Filter(_) => {
                if let Some(array) = value.as_array() {
                    for (i, v) in array.iter().enumerate() {
                        work.visit()?;
                        if let Selector::Filter(predicate) = selector
                            && !predicate.matches(v, work)?
                        {
                            continue;
                        }
                        child(Part::Index(i), v, work)?;
                    }
                } else if let Some(object) = value.as_object() {
                    for (key, v) in object {
                        work.visit()?;
                        if let Selector::Filter(predicate) = selector
                            && !predicate.matches(v, work)?
                        {
                            continue;
                        }
                        work.allocate(key.len())?;
                        child(Part::Key(key.clone()), v, work)?;
                    }
                }
            }
            Selector::Slice(start, stop, stride) => {
                if let Some(array) = value.as_array() {
                    let len = array.len() as i64;
                    let bound = |v: i64| if v < 0 { len + v } else { v };
                    let (mut i, end) = if *stride > 0 {
                        (
                            start.map_or(0, bound).clamp(0, len),
                            stop.map_or(len, bound).clamp(0, len),
                        )
                    } else {
                        (
                            start.map_or(len - 1, bound).clamp(-1, len - 1),
                            stop.map_or(-1, bound).clamp(-1, len - 1),
                        )
                    };
                    while if *stride > 0 { i < end } else { i > end } {
                        child(Part::Index(i as usize), &array[i as usize], work)?;
                        i = i.saturating_add(*stride);
                    }
                }
            }
        }
    }
    if step.recursive {
        // With recursive descent, evaluate the same selector against each descendant.
        match value {
            Value::Array(array) => {
                for (i, value) in array.iter().enumerate() {
                    location.push(Part::Index(i));
                    walk(value, steps, location, work, out)?;
                    location.pop();
                }
            }
            Value::Object(object) => {
                for (key, value) in object {
                    work.allocate(key.len())?;
                    location.push(Part::Key(key.clone()));
                    walk(value, steps, location, work, out)?;
                    location.pop();
                }
            }
            _ => {}
        }
    }
    Ok(())
}

pub(super) fn at_mut<'a>(mut value: &'a mut Value, location: &[Part]) -> Option<&'a mut Value> {
    for step in location {
        value = match step {
            Part::Key(key) => value.get_mut(key)?,
            Part::Index(i) => value.get_mut(i)?,
        };
    }
    Some(value)
}
