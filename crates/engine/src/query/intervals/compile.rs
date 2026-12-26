use super::{
    options::{IntervalOptions, Proximity},
    tree::{Relation, Rule},
    IntervalLeafTerm, IntervalsQuery, IntervalsWeight,
};
use crate::error::{AppError, Result};
use crate::query::{
    apply_boost, phrase_query, search_field, ClauseMode, CompileContext, HighlightSpec,
};
use crate::schema::analyze_terms;
use serde_json::{Map, Value};
use std::sync::Arc;
use tantivy::{
    query::{EmptyQuery, Query},
    schema::Field,
    Index, Term,
};

const MAX_DEPTH: usize = 12;
const MAX_NODES: usize = 128;

impl IntervalOptions<'_> {
    pub(in crate::query) fn compile(
        self,
        mode: ClauseMode,
        hl: &mut HighlightSpec,
        ctx: CompileContext<'_>,
    ) -> Result<Box<dyn Query>> {
        let field = self.field;
        let Some(spec) = search_field(ctx.schema, field)? else {
            return Ok(Box::new(EmptyQuery));
        };
        let Some(handle) = ctx.schema.field_handle(field) else {
            return Ok(Box::new(EmptyQuery));
        };
        let analyzer = spec.analyzer.unwrap_or_default().as_str();
        let scoring = mode == ClauseMode::Scoring;
        if !spec.positions {
            return Err(AppError::Invalid(format!(
                "intervals requires indexed positions on '{field}'"
            )));
        }
        let mut compiler = Compiler {
            field,
            handle,
            index: ctx.index,
            analyzer,
            lowercase: spec.lowercases_terms(),
            hl,
            leaves: Vec::new(),
            nodes: 0,
            expanded: 0,
        };
        let root = compiler.parse_rule(self.rule, 0)?;
        // A simple top-level match uses ordinary term/phrase scoring. Reuse
        // the same analysis for scoring and highlighting without building a tree.
        let rule = match root {
            ParsedRule {
                body: RuleBody::Match(tokens, proximity),
                filter: None,
            } if tokens.len() == 1 || (proximity.is_phrase() && !tokens.is_empty()) => {
                let query = phrase_query(handle, &tokens, 0, None)?;
                if scoring {
                    compiler.hl.add_analyzed_phrase(field, tokens, 0, false);
                }
                return Ok(apply_boost(query, Some(self.boost)));
            }
            other => compiler.build_rule(other, 0, scoring)?,
        };
        if let Rule::All(items, proximity) = &rule {
            // The compiler interns leaves in encounter order. Reuse the vector
            // when every term occurs once. Repeated terms need their own positions.
            let terms = if items.len() == compiler.leaves.len()
                && items
                    .iter()
                    .enumerate()
                    .all(|(i, item)| *item == Rule::Term(i))
            {
                Some(std::mem::take(&mut compiler.leaves))
            } else {
                items
                    .iter()
                    .map(|item| match item {
                        Rule::Term(i) => Some(compiler.leaves[*i].clone()),
                        _ => None,
                    })
                    .collect::<Option<Vec<_>>>()
            };
            if let Some(terms) = terms {
                return Ok(Box::new(IntervalsQuery::new(
                    handle,
                    terms,
                    proximity.ordered,
                    proximity.max_gaps,
                    self.boost,
                )));
            }
        }
        if rule == Rule::Empty {
            return Ok(Box::new(EmptyQuery));
        }
        Ok(Box::new(TreeQuery {
            field: handle,
            leaves: compiler.leaves,
            rule: Arc::new(rule),
            boost: self.boost,
        }))
    }
}

#[derive(Debug, Clone)]
struct TreeQuery {
    field: Field,
    leaves: Vec<IntervalLeafTerm>,
    rule: Arc<Rule>,
    boost: f32,
}
impl Query for TreeQuery {
    fn weight(
        &self,
        _: tantivy::query::EnableScoring<'_>,
    ) -> tantivy::Result<Box<dyn tantivy::query::Weight>> {
        Ok(Box::new(IntervalsWeight {
            field: self.field,
            groups: self.leaves.iter().cloned().map(|l| (l, 1)).collect(),
            ordered: false,
            max_gaps: None,
            boost: self.boost,
            tree: Some(Arc::clone(&self.rule)),
        }))
    }
}

struct ParsedRule<'a> {
    body: RuleBody<'a>,
    filter: Option<&'a Value>,
}

enum RuleBody<'a> {
    Match(Vec<(usize, String)>, Proximity),
    Prefix(&'a Map<String, Value>),
    Group(GroupOp, &'a [Value]),
}

#[derive(Clone, Copy)]
enum GroupOp {
    All(Proximity),
    Any,
}

struct Compiler<'a> {
    field: &'a str,
    handle: Field,
    index: &'a Index,
    analyzer: &'a str,
    lowercase: bool,
    hl: &'a mut HighlightSpec,
    leaves: Vec<IntervalLeafTerm>,
    nodes: usize,
    expanded: usize,
}
impl Compiler<'_> {
    fn charge(&mut self, n: usize) -> Result<()> {
        self.nodes += n;
        if self.nodes > MAX_NODES {
            return Err(AppError::Invalid(format!(
                "intervals exceeds {MAX_NODES} rules and tokens"
            )));
        }
        Ok(())
    }
    fn leaf(&mut self, term: IntervalLeafTerm) -> usize {
        if let Some(i) = self.leaves.iter().position(|t| *t == term) {
            return i;
        }
        self.leaves.push(term);
        self.leaves.len() - 1
    }
    // A shorter alternative can hide a longer one needed to satisfy the
    // parent's gap limit. Apply that limit before minimizing across branches.
    fn conjunction(&mut self, children: Vec<Rule>, proximity: Proximity) -> Result<Rule> {
        if proximity.max_gaps.is_none() || !children.iter().any(|c| matches!(c, Rule::Any(_))) {
            return Ok(Rule::All(children, proximity));
        }
        let mut branches = vec![vec![]];
        for child in children {
            let options = match child {
                Rule::Any(options) => options,
                c => vec![c],
            };
            if branches.len() * options.len() > 64 {
                return Err(AppError::Invalid(
                    "intervals exceeds 64 proximity alternatives".into(),
                ));
            }
            let mut next = Vec::new();
            for prefix in branches {
                for option in &options {
                    self.expanded += prefix.iter().map(Rule::cost).sum::<usize>() + option.cost();
                    if self.expanded > 4096 {
                        return Err(AppError::Invalid(
                            "intervals expansion budget exceeded".into(),
                        ));
                    }
                    let mut path = prefix.clone();
                    path.push(option.clone());
                    next.push(path);
                }
            }
            branches = next;
        }
        Ok(Rule::Any(
            branches
                .into_iter()
                .map(|items| Rule::All(items, proximity))
                .collect(),
        ))
    }

    fn parse_rule<'a>(
        &mut self,
        obj: &'a Map<String, Value>,
        depth: usize,
    ) -> Result<ParsedRule<'a>> {
        if depth > MAX_DEPTH {
            return Err(AppError::Invalid(format!(
                "intervals exceeds nesting depth {MAX_DEPTH}"
            )));
        }
        self.charge(1)?;
        // Preserve the existing top-level match preference for a legacy
        // match + prefix request. Nested objects must specify just one rule.
        let mut kinds = obj.iter().filter(|(k, _)| match k.as_str() {
            "boost" | "_name" => depth != 0,
            "prefix" => depth != 0 || !obj.contains_key("match"),
            _ => true,
        });
        let (name, raw) = kinds
            .next()
            .ok_or_else(|| AppError::Invalid("intervals requires a rule".into()))?;
        if kinds.next().is_some() {
            return Err(AppError::Invalid(
                "intervals requires a single rule per object".into(),
            ));
        }
        let raw = raw
            .as_object()
            .ok_or_else(|| AppError::Invalid("intervals rule must be an object".into()))?;
        // Every rule accepts a filter. Borrow it during validation and
        // defer compiling it until we know the base rule can match.
        let mut filter = None;
        let mut check_keys = |allowed: &[&str]| {
            for (key, value) in raw {
                if key == "filter" {
                    filter = Some(value);
                } else if !allowed.contains(&key.as_str()) {
                    return Err(AppError::Invalid(format!(
                        "unsupported intervals.{name} option '{key}'"
                    )));
                }
            }
            Ok(())
        };
        let body = match name.as_str() {
            "match" => {
                check_keys(&["query", "ordered", "max_gaps"])?;
                let query = raw
                    .get("query")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AppError::Invalid("intervals.match requires 'query'".into()))?;
                let proximity = Proximity::parse(raw)?;
                let tokens = analyze_terms(self.index, self.analyzer, query);
                self.charge(tokens.len())?;
                RuleBody::Match(tokens, proximity)
            }
            "prefix" => {
                check_keys(&["prefix", "max_expansions"])?;
                RuleBody::Prefix(raw)
            }
            "all_of" | "any_of" => {
                let op = if name == "all_of" {
                    check_keys(&["intervals", "ordered", "max_gaps"])?;
                    GroupOp::All(Proximity::parse(raw)?)
                } else {
                    check_keys(&["intervals"])?;
                    GroupOp::Any
                };
                let items = raw
                    .get("intervals")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AppError::Invalid(format!("intervals.{name} requires 'intervals' array"))
                    })?;
                RuleBody::Group(op, items)
            }
            _ => {
                return Err(AppError::Invalid(format!(
                    "unsupported intervals rule '{name}'"
                )))
            }
        };
        Ok(ParsedRule { body, filter })
    }

    fn rule(&mut self, obj: &Map<String, Value>, depth: usize, highlight: bool) -> Result<Rule> {
        let parsed = self.parse_rule(obj, depth)?;
        self.build_rule(parsed, depth, highlight)
    }

    fn build_rule(
        &mut self,
        parsed: ParsedRule<'_>,
        depth: usize,
        highlight: bool,
    ) -> Result<Rule> {
        let base = match parsed.body {
            RuleBody::Match(tokens, proximity) => self.match_rule(tokens, proximity, highlight)?,
            RuleBody::Prefix(raw) => self.prefix_rule(raw, highlight)?,
            RuleBody::Group(op, items) => self.group_rule(op, items, depth, highlight)?,
        };
        // Empty clauses short-circuit before filter validation.
        match parsed.filter {
            Some(filter) if base != Rule::Empty => self.filter_rule(base, filter, depth),
            _ => Ok(base),
        }
    }

    fn match_rule(
        &mut self,
        tokens: Vec<(usize, String)>,
        proximity: Proximity,
        highlight: bool,
    ) -> Result<Rule> {
        let mut term = |word: &str| {
            self.leaf(IntervalLeafTerm::Exact(Term::from_field_text(
                self.handle,
                word,
            )))
        };
        let rule = match tokens.as_slice() {
            [] => return Ok(Rule::Empty),
            [(_, word)] => Rule::Term(term(word)),
            [(first, _), ..] if proximity.is_phrase() => {
                let mut terms = Vec::with_capacity(tokens.len());
                for (pos, word) in &tokens {
                    let offset = pos
                        .checked_sub(*first)
                        .and_then(|n| u32::try_from(n).ok())
                        .ok_or_else(|| {
                            AppError::Invalid("interval token position out of range".into())
                        })?;
                    terms.push((term(word), offset));
                }
                Rule::Phrase(terms)
            }
            _ => Rule::All(
                tokens
                    .iter()
                    .map(|(_, word)| Rule::Term(term(word)))
                    .collect(),
                proximity,
            ),
        };
        if highlight {
            if matches!(rule, Rule::Term(_) | Rule::Phrase(_)) {
                self.hl.add_analyzed_phrase(self.field, tokens, 0, false);
            } else {
                self.hl
                    .add_terms(self.field, tokens.into_iter().map(|(_, w)| w));
            }
        }
        Ok(rule)
    }

    fn prefix_rule(&mut self, raw: &Map<String, Value>, highlight: bool) -> Result<Rule> {
        let text = raw
            .get("prefix")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| AppError::Invalid("intervals leaf prefix requires 'prefix'".into()))?;
        let prefix = if self.lowercase {
            text.to_lowercase()
        } else {
            text.to_owned()
        };
        let max_expansions = match raw.get("max_expansions") {
            None | Some(Value::Null) => 128,
            Some(n) => n
                .as_u64()
                .and_then(|n| usize::try_from(n).ok())
                .filter(|n| (1..=1024).contains(n))
                .ok_or_else(|| {
                    AppError::Invalid("interval prefix max_expansions must be 1..1024".into())
                })?,
        };
        if highlight {
            self.hl.add_prefix(self.field, prefix.clone());
        }
        Ok(Rule::Term(self.leaf(IntervalLeafTerm::Prefix {
            field: self.handle,
            prefix,
            max_expansions,
        })))
    }

    fn group_rule(
        &mut self,
        op: GroupOp,
        items: &[Value],
        depth: usize,
        highlight: bool,
    ) -> Result<Rule> {
        let mut children = Vec::with_capacity(items.len().min(MAX_NODES));
        for item in items {
            let child = self.rule(
                item.as_object()
                    .ok_or_else(|| AppError::Invalid("interval child must be an object".into()))?,
                depth + 1,
                highlight,
            )?;
            match (op, child) {
                (GroupOp::All(_), Rule::Empty) => return Ok(Rule::Empty),
                (GroupOp::Any, Rule::Empty) => continue,
                (GroupOp::Any, Rule::Any(items)) => children.extend(items),
                (_, other) => children.push(other),
            }
        }
        if children.is_empty() {
            return Ok(Rule::Empty);
        }
        match op {
            GroupOp::Any => Ok(Rule::Any(children)),
            GroupOp::All(proximity) => self.conjunction(children, proximity),
        }
    }

    fn filter_rule(&mut self, base: Rule, filter: &Value, depth: usize) -> Result<Rule> {
        let (name, reference) = filter
            .as_object()
            .filter(|f| f.len() == 1)
            .and_then(|f| f.iter().next())
            .ok_or_else(|| AppError::Invalid("interval filter requires one relation".into()))?;
        let relation = match name.as_str() {
            "before" => Relation::Before,
            "after" => Relation::After,
            "containing" => Relation::Containing,
            "contained_by" => Relation::ContainedBy,
            "not_containing" => Relation::NotContaining,
            "not_contained_by" => Relation::NotContainedBy,
            _ => {
                return Err(AppError::Invalid(format!(
                    "unsupported interval filter '{name}'"
                )))
            }
        };
        let reference = self.rule(
            reference
                .as_object()
                .ok_or_else(|| AppError::Invalid("interval filter requires a rule".into()))?,
            depth + 1,
            false,
        )?;
        Ok(Rule::Filter(Box::new(base), relation, Box::new(reference)))
    }
}
