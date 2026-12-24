use super::{
    options::{IntervalOptions, Proximity},
    tree::{Relation, Rule},
    IntervalLeafTerm, IntervalsQuery, IntervalsWeight,
};
use crate::engine::query::{
    apply_boost, phrase_query, search_field, ClauseMode, CompileContext, HighlightSpec,
};
use crate::engine::schema::analyze_terms;
use crate::error::{AppError, Result};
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
    pub(in crate::engine::query) fn compile(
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
        let rule = compiler.rule(self.rule, 0, scoring)?;
        let leaves = compiler.leaves;
        // Keep the existing single-term/phrase scoring and linear flat conjunction path.
        if let Some(query) = self
            .rule
            .get("match")
            .and_then(|v| v.get("query"))
            .and_then(Value::as_str)
        {
            if matches!(rule, Rule::Term(_) | Rule::Phrase(_)) {
                let tokens = analyze_terms(ctx.index, analyzer, query);
                return Ok(apply_boost(
                    phrase_query(handle, &tokens, 0, None),
                    Some(self.boost),
                ));
            }
        }
        if let Rule::All(items, proximity) = &rule {
            if items.iter().all(|item| matches!(item, Rule::Term(_))) {
                let terms = items
                    .iter()
                    .map(|item| match item {
                        Rule::Term(i) => leaves[*i].clone(),
                        _ => unreachable!(),
                    })
                    .collect();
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
            leaves,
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
            tree: Some(self.rule.clone()),
        }))
    }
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
    fn rule(&mut self, obj: &Map<String, Value>, depth: usize, highlight: bool) -> Result<Rule> {
        if depth > MAX_DEPTH {
            return Err(AppError::Invalid(format!(
                "intervals exceeds nesting depth {MAX_DEPTH}"
            )));
        }
        self.charge(1)?;
        // Preserve the existing top-level match preference for a legacy
        // match + prefix request. Nested objects must specify just one rule.
        let legacy = depth == 0 && obj.contains_key("match");
        let mut kinds = obj.keys().filter(|k| match k.as_str() {
            "boost" | "_name" => depth != 0,
            "prefix" => !legacy,
            _ => true,
        });
        let name = kinds
            .next()
            .ok_or_else(|| AppError::Invalid("intervals requires a rule".into()))?;
        if kinds.next().is_some() {
            return Err(AppError::Invalid(
                "intervals requires a single rule per object".into(),
            ));
        }
        let raw = obj[name]
            .as_object()
            .ok_or_else(|| AppError::Invalid("intervals rule must be an object".into()))?;
        let allowed: &[&str] = match name.as_str() {
            "match" => &["query", "ordered", "max_gaps", "filter"],
            "prefix" => &["prefix", "max_expansions", "filter"],
            "all_of" => &["intervals", "ordered", "max_gaps", "filter"],
            "any_of" => &["intervals", "filter"],
            _ => {
                return Err(AppError::Invalid(format!(
                    "unsupported intervals rule '{name}'"
                )))
            }
        };
        if let Some(k) = raw.keys().find(|key| !allowed.contains(&key.as_str())) {
            return Err(AppError::Invalid(format!(
                "unsupported intervals.{name} option '{k}'"
            )));
        }
        let base = match name.as_str() {
            "match" => {
                let query = raw
                    .get("query")
                    .and_then(Value::as_str)
                    .ok_or_else(|| AppError::Invalid("intervals.match requires 'query'".into()))?;
                let proximity = Proximity::parse(raw)?;
                let tokens = analyze_terms(self.index, self.analyzer, query);
                self.charge(tokens.len())?;
                if tokens.is_empty() {
                    return Ok(Rule::Empty);
                }
                let phrase = proximity.ordered && proximity.max_gaps == Some(0) && tokens.len() > 1;
                let first = tokens[0].0;
                let terms: Vec<_> = tokens
                    .iter()
                    .map(|(p, word)| {
                        (
                            self.leaf(IntervalLeafTerm::Exact(Term::from_field_text(
                                self.handle,
                                word,
                            ))),
                            (*p - first) as u32,
                        )
                    })
                    .collect();
                if highlight {
                    if phrase || (depth == 0 && tokens.len() == 1) {
                        self.hl.add_analyzed_phrase(self.field, tokens, 0, false);
                    } else {
                        self.hl
                            .add_terms(self.field, tokens.into_iter().map(|(_, w)| w));
                    }
                }
                if terms.len() == 1 {
                    Rule::Term(terms[0].0)
                } else if phrase {
                    Rule::Phrase(terms)
                } else {
                    Rule::All(
                        terms.into_iter().map(|(i, _)| Rule::Term(i)).collect(),
                        proximity,
                    )
                }
            }
            "prefix" => {
                let text = raw
                    .get("prefix")
                    .and_then(Value::as_str)
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| {
                        AppError::Invalid("intervals leaf prefix requires 'prefix'".into())
                    })?;
                let prefix = if self.lowercase {
                    text.to_lowercase()
                } else {
                    text.to_owned()
                };
                let max_expansions = match raw.get("max_expansions") {
                    None | Some(Value::Null) => 128,
                    Some(n) => n
                        .as_u64()
                        .filter(|n| (1..=1024).contains(n))
                        .ok_or_else(|| {
                            AppError::Invalid(
                                "interval prefix max_expansions must be 1..1024".into(),
                            )
                        })? as usize,
                };
                if highlight {
                    self.hl.add_prefix(self.field, prefix.clone());
                }
                Rule::Term(self.leaf(IntervalLeafTerm::Prefix {
                    field: self.handle,
                    prefix,
                    max_expansions,
                }))
            }
            _ => {
                let proximity = Proximity::parse(raw)?;
                let items = raw
                    .get("intervals")
                    .and_then(Value::as_array)
                    .ok_or_else(|| {
                        AppError::Invalid(format!("intervals.{name} requires 'intervals' array"))
                    })?;
                let mut children = Vec::new();
                for item in items {
                    let child = self.rule(
                        item.as_object().ok_or_else(|| {
                            AppError::Invalid("interval child must be an object".into())
                        })?,
                        depth + 1,
                        highlight,
                    )?;
                    if child == Rule::Empty {
                        if name == "all_of" {
                            return Ok(Rule::Empty);
                        }
                    } else if name == "any_of" {
                        match child {
                            Rule::Any(items) => children.extend(items),
                            other => children.push(other),
                        }
                    } else {
                        children.push(child);
                    }
                }
                if children.is_empty() {
                    return Ok(Rule::Empty);
                }
                if name == "any_of" {
                    Rule::Any(children)
                } else {
                    self.conjunction(children, proximity)?
                }
            }
        };
        let Some(filter) = raw.get("filter") else {
            return Ok(base);
        };
        let filter = filter
            .as_object()
            .filter(|f| f.len() == 1)
            .ok_or_else(|| AppError::Invalid("interval filter requires one relation".into()))?;
        let (name, reference) = filter.iter().next().unwrap();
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
