use std::cmp::Ordering;

use super::{Comparison, Definition, Document, Expr, Span, display, lookup_field, number_text};

pub(super) enum Plan {
    Full,
    Empty,
    Tag(String, Vec<u8>),
    Numeric {
        field: String,
        span: Span,
        descending: bool,
    },
    Filter(Expr, Box<Self>),
    Merge(Vec<(Expr, Self)>),
}

impl Plan {
    pub(super) fn new(schema: &Definition, expression: Expr, sort: Option<(String, bool)>) -> Self {
        let expr = simplify(expression, false);
        if matches!(expr, Expr::False) {
            return Self::Empty;
        }
        if let Some((field, descending)) = sort {
            return Self::Numeric {
                field,
                span: Span::ALL,
                descending,
            }
            .filter(expr);
        }
        Self::choose(schema, expr)
    }

    fn choose(schema: &Definition, expr: Expr) -> Self {
        match expr {
            Expr::True => Self::Full,
            Expr::False => Self::Empty,
            Expr::Tag(field, term, false) if indexed(schema, &field) => Self::Tag(field, term),
            Expr::Range(field, span) if indexed(schema, &field) => Self::Numeric {
                field,
                span,
                descending: false,
            },
            Expr::Compare(field, cmp, value)
                if indexed(schema, &field) && cmp != Comparison::Ne =>
            {
                Self::Numeric {
                    field,
                    span: cmp.span(value).unwrap(),
                    descending: false,
                }
            }
            Expr::And(mut terms) => {
                let (number, plan) = terms
                    .iter()
                    .cloned()
                    .enumerate()
                    .map(|(n, term)| (n, Self::choose(schema, term)))
                    .min_by_key(|(_, plan)| plan.cost())
                    .unwrap();
                if plan.cost() == u16::MAX {
                    Self::Full.filter(Expr::And(terms))
                } else {
                    terms.remove(number);
                    plan.filter(Expr::and(terms))
                }
            }
            Expr::Or(terms) => {
                let plans: Vec<_> = terms
                    .into_iter()
                    .map(|expr| {
                        let plan = Self::choose(schema, expr.clone());
                        (expr, plan)
                    })
                    .collect();
                if plans.iter().any(|(_, plan)| plan.cost() == u16::MAX) {
                    Self::Full.filter(Expr::or(plans.into_iter().map(|(expr, _)| expr).collect()))
                } else {
                    Self::Merge(plans)
                }
            }
            filter => Self::Full.filter(filter),
        }
    }

    fn filter(self, predicate: Expr) -> Self {
        match predicate {
            Expr::True => self,
            Expr::False => Self::Empty,
            predicate => Self::Filter(predicate, Box::new(self)),
        }
    }

    fn cost(&self) -> u16 {
        match self {
            Self::Empty => 0,
            Self::Numeric { span, .. } if span.min.next_up() == span.max => 1,
            Self::Tag(..) => 2,
            Self::Numeric { .. } => 3,
            Self::Merge(plans) => plans
                .iter()
                .fold(0, |cost: u16, (_, plan)| cost.saturating_add(plan.cost())),
            Self::Full => u16::MAX,
            Self::Filter(_, input) => input.cost(),
        }
    }

    pub(super) fn rank(&self, document: &Document, schema: &Definition) -> Option<Rank> {
        match self {
            Self::Full => Some(Rank::Key),
            Self::Empty => None,
            Self::Tag(field, term) => document.has_tag(schema, field, term).then_some(Rank::Key),
            Self::Numeric {
                field,
                span,
                descending,
            } => document
                .number(schema, field)
                .filter(|&number| span.contains(number))
                .map(|number| Rank::Score(number, *descending)),
            Self::Filter(expr, plan) => {
                if document.wrong_type || expr.matches(document, schema) {
                    plan.rank(document, schema)
                } else {
                    None
                }
            }
            Self::Merge(plans) => plans.iter().enumerate().find_map(|(n, (_, plan))| {
                plan.rank(document, schema)
                    .map(|rank| Rank::Branch(n, Box::new(rank)))
            }),
        }
    }

    pub(super) fn describe(&self, name: &str) -> String {
        match self {
            Self::Full => format!("full-scan {name}"),
            Self::Empty => "noop".to_owned(),
            Self::Tag(field, term) => format!("tag-scan {field}, {}", display(term)),
            Self::Numeric {
                field,
                span,
                descending,
            } => format!(
                "numeric-scan {field}, [{}, {}), {}",
                number_text(span.min),
                number_text(span.max),
                if *descending { "desc" } else { "asc" }
            ),
            Self::Filter(expr, input) => {
                format!("(filter {}: {})", describe_expr(expr), input.describe(name))
            }
            Self::Merge(plans) => {
                let mut branches = Vec::new();
                for (n, (expr, plan)) in plans.iter().enumerate() {
                    let mut branch = plan.describe(name);
                    let earlier = plans[..n]
                        .iter()
                        .filter(|(term, _)| !disjoint(expr, term))
                        .map(|(term, _)| simplify(term.clone(), true))
                        .collect::<Vec<_>>();
                    if !earlier.is_empty() {
                        branch =
                            format!("(filter {}: {branch})", describe_expr(&Expr::and(earlier)));
                    }
                    branches.push(branch);
                }
                format!("(merge {})", branches.join(", "))
            }
        }
    }
}

pub(super) enum Rank {
    Key,
    Score(f64, bool),
    Branch(usize, Box<Self>),
}

impl Rank {
    pub(super) fn bytes(&self) -> usize {
        let size = std::mem::size_of::<Self>();
        match self {
            Self::Branch(_, next) => size + next.bytes(),
            _ => size,
        }
    }

    pub(super) fn compare(&self, other: &Self, a_key: &[u8], b_key: &[u8]) -> Ordering {
        match (self, other) {
            (Self::Score(a, descending), Self::Score(b, _)) => {
                let order = a
                    .partial_cmp(b)
                    .unwrap_or(Ordering::Equal)
                    .then_with(|| a_key.cmp(b_key));
                if *descending { order.reverse() } else { order }
            }
            (Self::Branch(a, left), Self::Branch(b, right)) => {
                a.cmp(b).then_with(|| left.compare(right, a_key, b_key))
            }
            _ => a_key.cmp(b_key),
        }
    }
}

fn indexed(schema: &Definition, name: &str) -> bool {
    lookup_field(schema, name.as_bytes()).is_some_and(|field| !schema.fields[field].no_index)
}

fn disjoint(a: &Expr, b: &Expr) -> bool {
    matches!((as_span(a), as_span(b)), (Some((field, a)), Some((other, b)))
        if field == other && (a.max <= b.min || b.max <= a.min))
}

fn simplify(expr: Expr, invert: bool) -> Expr {
    match expr {
        Expr::Not(term) => simplify(*term, !invert),
        Expr::True => {
            if invert {
                Expr::False
            } else {
                Expr::True
            }
        }
        Expr::False => {
            if invert {
                Expr::True
            } else {
                Expr::False
            }
        }
        Expr::Tag(field, term, negated) => Expr::Tag(field, term, invert != negated),
        Expr::Compare(field, cmp, value) => {
            Expr::Compare(field, if invert { cmp.invert() } else { cmp }, value)
        }
        Expr::Range(field, span) => {
            if span.min >= span.max {
                return simplify(Expr::False, invert);
            }
            if span == Span::ALL {
                return simplify(Expr::True, invert);
            }
            if invert {
                let mut ranges = Vec::new();
                if span.min.is_finite() {
                    ranges.push(Expr::Range(
                        field.clone(),
                        Span {
                            min: f64::NEG_INFINITY,
                            max: span.min,
                        },
                    ));
                }
                if span.max.is_finite() {
                    ranges.push(Expr::Range(
                        field,
                        Span {
                            min: span.max,
                            max: f64::INFINITY,
                        },
                    ));
                }
                Expr::or(ranges)
            } else {
                Expr::Range(field, span)
            }
        }
        Expr::And(terms) => simplify_terms(terms, !invert, invert),
        Expr::Or(terms) => simplify_terms(terms, invert, invert),
    }
}

fn simplify_terms(terms: Vec<Expr>, and: bool, invert: bool) -> Expr {
    let mut result = Vec::new();
    for term in terms {
        match simplify(term, invert) {
            Expr::True if !and => return Expr::True,
            Expr::False if and => return Expr::False,
            Expr::True | Expr::False => {}
            Expr::And(children) if and => result.extend(children),
            Expr::Or(children) if !and => result.extend(children),
            term if !result.contains(&term) => result.push(term),
            _ => {}
        }
    }
    combine_ranges(result, and)
}

fn combine_ranges(mut terms: Vec<Expr>, and: bool) -> Expr {
    // Coalesce related comparisons, while preserving the left-to-right order
    // of independent branches that can determine result order.
    let mut i = 0;
    while i < terms.len() {
        let mut j = i + 1;
        while j < terms.len() {
            let Some((a_name, a)) = as_span(&terms[i]) else {
                break;
            };
            let Some((b_name, b)) = as_span(&terms[j]) else {
                j += 1;
                continue;
            };
            if a_name != b_name || (!and && (a.max < b.min || b.max < a.min)) {
                j += 1;
                continue;
            }
            let span = if and {
                Span {
                    min: a.min.max(b.min),
                    max: a.max.min(b.max),
                }
            } else {
                Span {
                    min: a.min.min(b.min),
                    max: a.max.max(b.max),
                }
            };
            if and && span.min >= span.max {
                return Expr::False;
            }
            if !and && span == Span::ALL {
                return Expr::True;
            }
            terms[i] = Expr::Range(a_name.to_owned(), span);
            terms.remove(j);
            j = i + 1;
        }
        i += 1;
    }
    if and {
        for term in &mut terms {
            if let Expr::Compare(field, cmp, value) = term
                && matches!(
                    cmp,
                    Comparison::Lt | Comparison::Le | Comparison::Gt | Comparison::Ge
                )
            {
                *term = Expr::Range(field.clone(), cmp.span(*value).unwrap());
            }
        }
        // The reference groups numeric ranges by attribute before choosing a
        // scan. Tag predicates retain their original relative order.
        terms.sort_by(|a, b| match (as_span(a), as_span(b)) {
            (Some((a, _)), Some((b, _))) => a.cmp(b),
            (Some(_), None) => Ordering::Greater,
            (None, Some(_)) => Ordering::Less,
            (None, None) => Ordering::Equal,
        });
    }
    if terms.is_empty() {
        if and { Expr::True } else { Expr::False }
    } else if and {
        Expr::and(terms)
    } else {
        Expr::or(terms)
    }
}

fn as_span(expr: &Expr) -> Option<(&str, Span)> {
    match expr {
        Expr::Range(field, span) => Some((field, *span)),
        Expr::Compare(field, cmp, n) => cmp.span(*n).map(|span| (field.as_str(), span)),
        _ => None,
    }
}

fn describe_expr(expr: &Expr) -> String {
    match expr {
        Expr::True => "true".to_owned(),
        Expr::False => "false".to_owned(),
        Expr::Tag(field, term, invert) => {
            let term = String::from_utf8_lossy(term);
            let negation = if *invert { "not " } else { "" };
            format!("{negation}{field} hastag {term:?}")
        }
        Expr::Range(field, span) if span.min == f64::NEG_INFINITY => {
            format!("{field} < {}", number_text(span.max))
        }
        Expr::Range(field, span) if span.max == f64::INFINITY => {
            format!("{field} >= {}", number_text(span.min))
        }
        Expr::Range(field, span) => format!(
            "(and {field} >= {}, {field} < {})",
            number_text(span.min),
            number_text(span.max)
        ),
        Expr::Compare(field, cmp, number) => {
            format!("{field} {} {}", cmp.label(), number_text(*number))
        }
        Expr::Not(term) => format!("not {}", describe_expr(term)),
        Expr::Or(terms) | Expr::And(terms) => {
            let op = if matches!(expr, Expr::And(_)) {
                "and"
            } else {
                "or"
            };
            let mut rendered = Vec::new();
            for term in terms {
                if op == "and"
                    && let Expr::Range(field, span) = term
                    && span.min.is_finite()
                    && span.max.is_finite()
                {
                    rendered.push(format!("{field} >= {}", number_text(span.min)));
                    rendered.push(format!("{field} < {}", number_text(span.max)));
                } else {
                    rendered.push(describe_expr(term));
                }
            }
            let terms = rendered.join(", ");
            format!("({op} {terms})")
        }
    }
}
