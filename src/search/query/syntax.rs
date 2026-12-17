use bytes::Bytes;

use crate::command::search::Query;
use crate::resp::Reply;

use super::{Comparison, Expr, Span};

const MAX_QUERY: usize = 8192;
const MAX_PREDICATES: usize = 64;
const MAX_NESTING: usize = 16;

fn invalid() -> Reply {
    Reply::error("ERR invalid syntax")
}

pub(super) fn parse(query: &mut Query) -> Result<Expr, Reply> {
    if query.text.len() > MAX_QUERY {
        return Err(crate::search::limit());
    }
    // Clone the shared byte buffer so the SQL parser can also populate options.
    let text = query.text.clone();
    let text = std::str::from_utf8(&text).map_err(|_| invalid())?;
    let mut input = Input {
        remaining: text,
        atoms: MAX_PREDICATES,
    };
    let expr = if query.index.is_some() {
        native_or(&mut input, &query.params, 0)?
    } else {
        sql(&mut input, query)?
    };
    if !input.rest().is_empty() {
        return Err(invalid());
    }
    Ok(expr)
}

struct Input<'a> {
    remaining: &'a str,
    atoms: usize,
}

impl<'a> Input<'a> {
    fn rest(&mut self) -> &'a str {
        self.remaining = self
            .remaining
            .trim_start_matches(|c: char| c.is_ascii_whitespace());
        self.remaining
    }

    fn take(&mut self, literal: &str) -> bool {
        if let Some(next) = self.rest().strip_prefix(literal) {
            self.remaining = next;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, literal: &str) -> Result<(), Reply> {
        if self.take(literal) {
            Ok(())
        } else {
            Err(invalid())
        }
    }

    fn word(&mut self) -> Result<&'a str, Reply> {
        let word = self.rest();
        let end = word
            .find(|c: char| !c.is_alphanumeric() && c != '_')
            .unwrap_or(word.len());
        if end == 0 {
            return Err(invalid());
        }
        self.remaining = &word[end..];
        Ok(&word[..end])
    }

    fn keyword(&mut self, keyword: &str) -> bool {
        let before = self.remaining;
        if self.word().ok() == Some(keyword) {
            true
        } else {
            self.remaining = before;
            false
        }
    }

    fn expect_keyword(&mut self, keyword: &str) -> Result<(), Reply> {
        if self.keyword(keyword) {
            Ok(())
        } else {
            Err(invalid())
        }
    }

    fn term(&mut self, quoted: bool) -> Result<Vec<u8>, Reply> {
        let text = if quoted { self.remaining } else { self.rest() };
        if !quoted {
            let end = text
                .find(|c: char| c.is_ascii_whitespace() || matches!(c, '|' | '}'))
                .unwrap_or(text.len());
            let candidate = &text[..end];
            if numeric_tag(candidate) {
                self.remaining = &text[end..];
                return Ok(candidate.as_bytes().to_vec());
            }
        }
        let mut iter = text.char_indices();
        let mut value = String::new();
        while let Some((at, ch)) = iter.next() {
            if ch == '\\' {
                let (_, next) = iter.next().ok_or_else(invalid)?;
                value.push(next);
            } else if quoted {
                if ch == '"' {
                    self.remaining = &self.remaining[at + 1..];
                    return Ok(value.into_bytes());
                }
                value.push(ch);
            } else if ch.is_alphanumeric() || ch == '_' {
                value.push(ch);
            } else {
                self.remaining = &self.remaining[at..];
                return if value.is_empty() {
                    Err(invalid())
                } else {
                    Ok(value.into_bytes())
                };
            }
        }
        self.remaining = "";
        if quoted || value.is_empty() {
            Err(invalid())
        } else {
            Ok(value.into_bytes())
        }
    }

    fn atom(&mut self, depth: usize) -> Result<(), Reply> {
        if depth > MAX_NESTING || self.atoms == 0 {
            return Err(crate::search::limit());
        }
        self.atoms -= 1;
        Ok(())
    }

    fn number(&mut self) -> Result<f64, Reply> {
        let rest = self.rest();
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && !matches!(c, '.' | '+' | '-'))
            .unwrap_or(rest.len());
        self.remaining = &rest[end..];
        parse_number(&rest[..end]).ok_or_else(invalid)
    }

    fn count(&mut self) -> Result<usize, Reply> {
        let rest = self.rest();
        let end = rest
            .find(|c: char| !c.is_ascii_digit())
            .unwrap_or(rest.len());
        self.remaining = &rest[end..];
        rest[..end].parse().map_err(|_| invalid())
    }
}

fn numeric_tag(term: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    let term = term.strip_prefix('-').unwrap_or(term);
    let mantissa = match term.split_once(['e', 'E']) {
        Some((mantissa, exponent))
            if digits(exponent.strip_prefix(['-', '+']).unwrap_or(exponent)) =>
        {
            mantissa
        }
        Some(_) => return false,
        None => term,
    };
    match mantissa.split_once('.') {
        Some((whole, fraction)) => digits(whole) && digits(fraction),
        None => digits(mantissa),
    }
}

fn parse_number(raw: &str) -> Option<f64> {
    match raw {
        "inf" | "+inf" => Some(f64::INFINITY),
        "-inf" => Some(f64::NEG_INFINITY),
        _ if raw
            .trim_start_matches('-')
            .as_bytes()
            .first()
            .is_some_and(u8::is_ascii_digit) =>
        {
            raw.parse::<f64>().ok().filter(|n| n.is_finite())
        }
        _ => None,
    }
}

fn parameter<'a>(name: &str, params: &'a [(Bytes, Bytes)]) -> Result<&'a Bytes, Reply> {
    params
        .iter()
        .find(|(key, _)| key.as_ref() == name.as_bytes())
        .map(|(_, value)| value)
        .ok_or_else(|| Reply::error(format!("ERR parameter with name `{name}` not found")))
}

fn native_or(
    input: &mut Input<'_>,
    params: &[(Bytes, Bytes)],
    depth: usize,
) -> Result<Expr, Reply> {
    let mut terms = vec![native_and(input, params, depth)?];
    while input.take("|") {
        terms.push(native_and(input, params, depth)?);
    }
    Ok(Expr::or(terms))
}

fn native_and(
    input: &mut Input<'_>,
    params: &[(Bytes, Bytes)],
    depth: usize,
) -> Result<Expr, Reply> {
    let mut terms = vec![native_atom(input, params, depth)?];
    while input.rest().starts_with(['@', '*', '(', '-']) {
        terms.push(native_atom(input, params, depth)?);
    }
    Ok(Expr::and(terms))
}

fn native_atom(
    input: &mut Input<'_>,
    params: &[(Bytes, Bytes)],
    depth: usize,
) -> Result<Expr, Reply> {
    input.atom(depth)?;
    if input.take("-") {
        return Ok(Expr::Not(Box::new(native_atom(input, params, depth + 1)?)));
    }
    if input.take("(") {
        let expr = native_or(input, params, depth + 1)?;
        input.expect(")")?;
        return Ok(expr);
    }
    if input.take("*") {
        return Ok(Expr::True);
    }
    input.expect("@")?;
    let field = input.word()?.to_owned();
    input.expect(":")?;
    if input.take("{") {
        let mut terms = Vec::new();
        loop {
            input.atom(depth)?;
            let term = if input.take("$") {
                parameter(input.word()?, params)?.to_vec()
            } else {
                let quoted = input.take("\"");
                input.term(quoted)?
            };
            terms.push(Expr::Tag(field.clone(), term, false));
            if !input.take("|") {
                break;
            }
        }
        input.expect("}")?;
        Ok(Expr::or(terms))
    } else {
        input.expect("[")?;
        let (lower, exclude_lower) = endpoint(input, params)?;
        let (upper, exclude_upper) = endpoint(input, params)?;
        input.expect("]")?;
        if lower == f64::INFINITY {
            return Err(Reply::error(
                "ERR it's not allowed to set the lower bound as positive infinity",
            ));
        }
        if upper == f64::NEG_INFINITY {
            return Err(Reply::error(
                "ERR it's not allowed to set the upper bound as negative infinity",
            ));
        }
        let min = if exclude_lower {
            lower.next_up()
        } else {
            lower
        };
        let max = if exclude_upper {
            upper
        } else {
            upper.next_up()
        };
        Ok(Expr::Range(field, Span { min, max }))
    }
}

fn endpoint(input: &mut Input<'_>, params: &[(Bytes, Bytes)]) -> Result<(f64, bool), Reply> {
    let exclude = input.take("(");
    let n = if input.take("$") {
        let value = parameter(input.word()?, params)?;
        std::str::from_utf8(value)
            .ok()
            .and_then(parse_number)
            .ok_or_else(|| Reply::error("ERR not started as a number"))?
    } else {
        input.number()?
    };
    Ok((n, exclude))
}

fn sql(input: &mut Input<'_>, query: &mut Query) -> Result<Expr, Reply> {
    input.expect_keyword("select")?;
    if !input.take("*") {
        loop {
            query
                .projection
                .push(Bytes::copy_from_slice(input.word()?.as_bytes()));
            if query.projection.len() > crate::search::MAX_FIELDS {
                return Err(crate::search::limit());
            }
            if !input.take(",") {
                break;
            }
        }
    }
    input.expect_keyword("from")?;
    query.index = Some(Bytes::copy_from_slice(input.word()?.as_bytes()));
    let expr = if input.keyword("where") {
        sql_or(input, 0)?
    } else {
        Expr::True
    };
    if input.keyword("order") {
        input.expect_keyword("by")?;
        let field = Bytes::copy_from_slice(input.word()?.as_bytes());
        let descending = input.keyword("desc");
        if !descending {
            input.keyword("asc");
        }
        query.sort = Some((field, descending));
    }
    if input.keyword("limit") {
        let first = input.count()?;
        query.limit = Some(if input.take(",") {
            (first, input.count()?)
        } else {
            (0, first)
        });
    }
    Ok(expr)
}

fn sql_or(input: &mut Input<'_>, depth: usize) -> Result<Expr, Reply> {
    let mut terms = vec![sql_and(input, depth)?];
    while input.keyword("or") {
        terms.push(sql_and(input, depth)?);
    }
    Ok(Expr::or(terms))
}

fn sql_and(input: &mut Input<'_>, depth: usize) -> Result<Expr, Reply> {
    let mut terms = vec![sql_atom(input, depth)?];
    while input.keyword("and") {
        terms.push(sql_atom(input, depth)?);
    }
    Ok(Expr::and(terms))
}

fn sql_atom(input: &mut Input<'_>, depth: usize) -> Result<Expr, Reply> {
    input.atom(depth)?;
    if input.keyword("not") {
        return Ok(Expr::Not(Box::new(sql_atom(input, depth + 1)?)));
    }
    if input.take("(") {
        let expr = sql_or(input, depth + 1)?;
        input.expect(")")?;
        return Ok(expr);
    }
    if input.keyword("true") {
        return Ok(Expr::True);
    }
    if input.keyword("false") {
        return Ok(Expr::False);
    }
    let field = input.word()?.to_owned();
    if input.keyword("hastag") {
        input.expect("\"")?;
        return Ok(Expr::Tag(field, input.term(true)?, false));
    }
    for (token, comparison) in Comparison::TOKENS {
        if input.take(token) {
            let number = input.number()?;
            if number.is_finite() {
                return Ok(Expr::Compare(field, comparison, number));
            }
            break;
        }
    }
    Err(invalid())
}
