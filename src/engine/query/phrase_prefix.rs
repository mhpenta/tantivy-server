use std::collections::BTreeSet;

use tantivy::fieldnorm::FieldNormReader;
use tantivy::postings::{Postings, SegmentPostings};
use tantivy::query::{
    Bm25Weight, BooleanQuery, EmptyScorer, EnableScoring, Explanation, Occur, Query, Scorer,
    TermQuery, Weight,
};
use tantivy::schema::{Field, IndexRecordOption};
use tantivy::{DocId, DocSet, Score, Searcher, SegmentReader, TantivyError, Term, TERMINATED};

const DEFAULT_MAX_EXPANSIONS: u32 = 50;

/// Compute the exclusive upper bound byte sequence for a prefix range scan.
fn prefix_end(prefix_start: &[u8]) -> Option<Vec<u8>> {
    let mut res = prefix_start.to_owned();
    while !res.is_empty() {
        let end = res.len() - 1;
        if res[end] == u8::MAX {
            res.pop();
        } else {
            res[end] += 1;
            return Some(res);
        }
    }
    None
}

/// Expand `prefix` up to `max_expansions` unique matching terms in lexicographical order
/// across all segments of `searcher`.
fn expand_prefix_in_searcher(
    searcher: &Searcher,
    field: Field,
    prefix: &Term,
    max_expansions: u32,
) -> tantivy::Result<Vec<Term>> {
    if max_expansions == 0 {
        return Ok(Vec::new());
    }
    let limit = max_expansions as usize;
    let prefix_bytes = prefix.serialized_value_bytes();
    let end_bytes = prefix_end(prefix_bytes);
    let mut unique_keys: BTreeSet<Vec<u8>> = BTreeSet::new();

    for reader in searcher.segment_readers() {
        let inv = reader.inverted_index(field)?;
        let mut range = inv.terms().range().ge(prefix_bytes);
        if let Some(ref end) = end_bytes {
            range = range.lt(end);
        }
        let mut stream = range.into_stream()?;
        let mut taken = 0usize;
        while stream.advance() && taken < limit {
            unique_keys.insert(stream.key().to_vec());
            taken += 1;
        }
    }

    let typ = prefix.typ();
    let mut out = Vec::with_capacity(unique_keys.len().min(limit));
    for key in unique_keys.into_iter().take(limit) {
        let mut term = prefix.clone();
        term.clear_with_type(typ);
        term.append_bytes(&key);
        out.push(term);
    }
    Ok(out)
}

/// Expand `prefix` up to `max_expansions` matching terms in a single segment.
fn expand_prefix_in_segment(
    reader: &SegmentReader,
    field: Field,
    prefix: &Term,
    max_expansions: u32,
) -> tantivy::Result<Vec<Term>> {
    if max_expansions == 0 {
        return Ok(Vec::new());
    }
    let limit = max_expansions as usize;
    let inv = reader.inverted_index(field)?;
    let prefix_bytes = prefix.serialized_value_bytes();
    let end_bytes = prefix_end(prefix_bytes);
    let mut range = inv.terms().range().ge(prefix_bytes);
    if let Some(ref end) = end_bytes {
        range = range.lt(end);
    }
    let mut stream = range.into_stream()?;
    let typ = prefix.typ();
    let mut out = Vec::with_capacity(limit.min(64));
    while stream.advance() && out.len() < limit {
        let key = stream.key();
        let mut term = prefix.clone();
        term.clear_with_type(typ);
        term.append_bytes(key);
        out.push(term);
    }
    Ok(out)
}

/// ES-compatible `match_phrase_prefix` query with full BM25 scoring and boost propagation.
///
/// Tantivy's built-in `PhrasePrefixScorer` drops BM25 and `boost` for 2-token phrase-prefix
/// queries (`PhraseKind::SinglePrefix` returns a flat `1.0`), and omits expanded suffix terms
/// from BM25 IDF for 3+ token queries. This implementation mirrors Lucene/ES `MultiPhraseQuery`:
/// - Expands the trailing prefix token up to `max_expansions` terms across the searcher.
/// - For single-token queries, scores the expanded disjunction with BM25 + boost.
/// - For multi-token queries, computes `Bm25Weight::for_terms` over the non-prefix terms plus
///   the expanded suffix terms, multiplies by `boost`, and scores using the actual matched
///   `phrase_count` and document fieldnorm.
#[derive(Clone, Debug)]
pub struct ScoredPhrasePrefixQuery {
    field: Field,
    phrase_terms: Vec<(usize, Term)>,
    prefix: (usize, Term),
    slop: u32,
    max_expansions: u32,
}

impl ScoredPhrasePrefixQuery {
    pub fn new_with_offset(mut terms: Vec<(usize, Term)>) -> Self {
        assert!(
            !terms.is_empty(),
            "ScoredPhrasePrefixQuery requires at least one term"
        );
        terms.sort_by_key(|&(offset, _)| offset);
        let field = terms[0].1.field();
        assert!(
            terms[1..].iter().all(|(_, t)| t.field() == field),
            "All terms in ScoredPhrasePrefixQuery must belong to the same field"
        );
        let prefix = terms.pop().unwrap();
        Self {
            field,
            phrase_terms: terms,
            prefix,
            slop: 0,
            max_expansions: DEFAULT_MAX_EXPANSIONS,
        }
    }

    pub fn set_max_expansions(&mut self, value: u32) {
        self.max_expansions = value;
    }

    pub fn set_slop(&mut self, value: u32) {
        self.slop = value;
    }
}

struct EmptyWeight;

impl Weight for EmptyWeight {
    fn scorer(&self, _reader: &SegmentReader, _boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        Ok(Box::new(EmptyScorer))
    }

    fn explain(&self, _reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        Err(TantivyError::InvalidArgument(format!(
            "Document #({doc}) does not match"
        )))
    }
}

impl Query for ScoredPhrasePrefixQuery {
    fn weight(&self, enable_scoring: EnableScoring<'_>) -> tantivy::Result<Box<dyn Weight>> {
        if self.max_expansions == 0 {
            return Ok(Box::new(EmptyWeight));
        }

        // Single-token phrase prefix: expand matching terms into a scored disjunction.
        if self.phrase_terms.is_empty() {
            match enable_scoring {
                EnableScoring::Enabled { searcher, .. } => {
                    let expanded = expand_prefix_in_searcher(
                        searcher,
                        self.field,
                        &self.prefix.1,
                        self.max_expansions,
                    )?;
                    if expanded.is_empty() {
                        return Ok(Box::new(EmptyWeight));
                    }
                    let clauses: Vec<(Occur, Box<dyn Query>)> = expanded
                        .into_iter()
                        .map(|t| {
                            let q: Box<dyn Query> =
                                Box::new(TermQuery::new(t, IndexRecordOption::WithFreqs));
                            (Occur::Should, q)
                        })
                        .collect();
                    let bq = BooleanQuery::new(clauses);
                    return bq.weight(enable_scoring);
                }
                EnableScoring::Disabled { .. } => {
                    return Ok(Box::new(UnscoredSinglePrefixWeight {
                        field: self.field,
                        prefix: self.prefix.1.clone(),
                        max_expansions: self.max_expansions,
                    }));
                }
            }
        }

        // Multi-token phrase prefix requires positions.
        let schema = enable_scoring.schema();
        let field_entry = schema.get_field_entry(self.field);
        let has_positions = field_entry
            .field_type()
            .get_index_record_option()
            .map(IndexRecordOption::has_positions)
            .unwrap_or(false);
        if !has_positions {
            let field_name = field_entry.name();
            return Err(TantivyError::SchemaError(format!(
                "Applied match_phrase_prefix query on field {field_name:?}, which does not have positions indexed"
            )));
        }

        let (expanded_terms, bm25_weight) = match enable_scoring {
            EnableScoring::Enabled { searcher, .. } => {
                let expanded = expand_prefix_in_searcher(
                    searcher,
                    self.field,
                    &self.prefix.1,
                    self.max_expansions,
                )?;
                if expanded.is_empty() {
                    return Ok(Box::new(EmptyWeight));
                }
                // Check total_num_docs / total_num_tokens before computing BM25 to avoid NaN on empty indexes.
                let mut total_docs = 0u64;
                let mut total_tokens = 0u64;
                for sr in searcher.segment_readers() {
                    total_docs += u64::from(sr.max_doc());
                    total_tokens += sr.inverted_index(self.field)?.total_num_tokens();
                }
                if total_docs == 0 || total_tokens == 0 {
                    return Ok(Box::new(EmptyWeight));
                }

                // Lucene MultiPhraseQuery IDF: sum of non-prefix term IDFs + expanded suffix term IDFs.
                let mut all_terms: Vec<Term> =
                    Vec::with_capacity(self.phrase_terms.len() + expanded.len());
                for (_, t) in &self.phrase_terms {
                    all_terms.push(t.clone());
                }
                all_terms.extend(expanded.iter().cloned());
                let bm25 = Bm25Weight::for_terms(searcher, &all_terms)?;
                (Some(expanded), Some(bm25))
            }
            EnableScoring::Disabled { .. } => (None, None),
        };

        Ok(Box::new(ScoredPhrasePrefixWeight {
            field: self.field,
            phrase_terms: self.phrase_terms.clone(),
            prefix: self.prefix.clone(),
            slop: self.slop,
            max_expansions: self.max_expansions,
            expanded_terms,
            bm25_weight,
        }))
    }

    fn query_terms<'a>(&'a self, visitor: &mut dyn FnMut(&'a Term, bool)) {
        for (_, term) in &self.phrase_terms {
            visitor(term, true);
        }
    }
}

struct UnscoredSinglePrefixWeight {
    field: Field,
    prefix: Term,
    max_expansions: u32,
}

impl Weight for UnscoredSinglePrefixWeight {
    fn scorer(&self, reader: &SegmentReader, _boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        let terms =
            expand_prefix_in_segment(reader, self.field, &self.prefix, self.max_expansions)?;
        if terms.is_empty() {
            return Ok(Box::new(EmptyScorer));
        }
        let inv = reader.inverted_index(self.field)?;
        let mut postings = Vec::with_capacity(terms.len());
        for t in &terms {
            if let Some(p) = inv.read_postings(t, IndexRecordOption::Basic)? {
                if p.doc() != TERMINATED {
                    postings.push(p);
                }
            }
        }
        if postings.is_empty() {
            return Ok(Box::new(EmptyScorer));
        }
        Ok(Box::new(UnscoredUnionScorer::new(postings)))
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let mut s = self.scorer(reader, 1.0)?;
        if s.seek(doc) != doc {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        Ok(Explanation::new("UnscoredSinglePrefix", 1.0))
    }
}

struct UnscoredUnionScorer {
    postings: Vec<SegmentPostings>,
    current_doc: DocId,
}

impl UnscoredUnionScorer {
    fn new(postings: Vec<SegmentPostings>) -> Self {
        let current_doc = postings.iter().map(|p| p.doc()).min().unwrap_or(TERMINATED);
        Self {
            postings,
            current_doc,
        }
    }
}

impl DocSet for UnscoredUnionScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        let prev = self.current_doc;
        let mut next = TERMINATED;
        for p in &mut self.postings {
            let mut d = p.doc();
            if d == prev {
                d = p.advance();
            }
            if d < next {
                next = d;
            }
        }
        self.current_doc = next;
        next
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc {
            return self.current_doc;
        }
        let mut next = TERMINATED;
        for p in &mut self.postings {
            let d = if p.doc() < target {
                p.seek(target)
            } else {
                p.doc()
            };
            if d < next {
                next = d;
            }
        }
        self.current_doc = next;
        next
    }

    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.postings
            .iter()
            .map(|p| p.size_hint())
            .max()
            .unwrap_or(0)
    }
}

impl Scorer for UnscoredUnionScorer {
    fn score(&mut self) -> Score {
        1.0
    }
}

struct ScoredPhrasePrefixWeight {
    field: Field,
    phrase_terms: Vec<(usize, Term)>,
    prefix: (usize, Term),
    slop: u32,
    max_expansions: u32,
    expanded_terms: Option<Vec<Term>>,
    bm25_weight: Option<Bm25Weight>,
}

impl ScoredPhrasePrefixWeight {
    fn fieldnorm_reader(&self, reader: &SegmentReader) -> tantivy::Result<FieldNormReader> {
        if self.bm25_weight.is_some() {
            if let Some(fn_reader) = reader.fieldnorms_readers().get_field(self.field)? {
                return Ok(fn_reader);
            }
        }
        Ok(FieldNormReader::constant(reader.max_doc(), 1))
    }

    fn build_scorer(
        &self,
        reader: &SegmentReader,
        boost: Score,
    ) -> tantivy::Result<Option<ScoredPhrasePrefixScorer>> {
        let inv = reader.inverted_index(self.field)?;

        let mut phrase_postings: Vec<(usize, SegmentPostings)> =
            Vec::with_capacity(self.phrase_terms.len());
        for &(offset, ref term) in &self.phrase_terms {
            let Some(p) = inv.read_postings(term, IndexRecordOption::WithFreqsAndPositions)? else {
                return Ok(None);
            };
            if p.doc() == TERMINATED {
                return Ok(None);
            }
            phrase_postings.push((offset, p));
        }

        let suffix_terms_owned: Vec<Term>;
        let suffix_terms: &[Term] = match self.expanded_terms {
            Some(ref terms) => terms.as_slice(),
            None => {
                suffix_terms_owned = expand_prefix_in_segment(
                    reader,
                    self.field,
                    &self.prefix.1,
                    self.max_expansions,
                )?;
                suffix_terms_owned.as_slice()
            }
        };

        let mut suffixes: Vec<SegmentPostings> = Vec::with_capacity(suffix_terms.len());
        for term in suffix_terms {
            if let Some(p) = inv.read_postings(term, IndexRecordOption::WithFreqsAndPositions)? {
                if p.doc() != TERMINATED {
                    suffixes.push(p);
                }
            }
        }
        if suffixes.is_empty() {
            return Ok(None);
        }

        let similarity_weight = self.bm25_weight.as_ref().map(|w| w.boost_by(boost));
        let fieldnorm_reader = self.fieldnorm_reader(reader)?;

        Ok(Some(ScoredPhrasePrefixScorer::new(
            phrase_postings,
            suffixes,
            self.prefix.0,
            self.slop,
            similarity_weight,
            fieldnorm_reader,
        )))
    }
}

impl Weight for ScoredPhrasePrefixWeight {
    fn scorer(&self, reader: &SegmentReader, boost: Score) -> tantivy::Result<Box<dyn Scorer>> {
        match self.build_scorer(reader, boost)? {
            Some(s) if s.doc() != TERMINATED => Ok(Box::new(s)),
            _ => Ok(Box::new(EmptyScorer)),
        }
    }

    fn explain(&self, reader: &SegmentReader, doc: DocId) -> tantivy::Result<Explanation> {
        let Some(mut scorer) = self.build_scorer(reader, 1.0)? else {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        };
        if scorer.seek(doc) != doc {
            return Err(TantivyError::InvalidArgument(format!(
                "Document #({doc}) does not match"
            )));
        }
        let fieldnorm_id = scorer.fieldnorm_reader.fieldnorm_id(doc);
        let phrase_count = scorer.phrase_count;
        let mut explanation = Explanation::new("ScoredPhrasePrefixScorer", scorer.score());
        if let Some(ref bm25) = self.bm25_weight {
            explanation.add_detail(bm25.explain(fieldnorm_id, phrase_count));
        }
        Ok(explanation)
    }
}

struct TermPostingEntry {
    offset: usize,
    shift: u32,
    postings: SegmentPostings,
    positions: Vec<u32>,
}

struct ScoredPhrasePrefixScorer {
    /// Non-prefix phrase terms sorted by ascending `size_hint()` for fast intersection.
    phrase_terms: Vec<TermPostingEntry>,
    /// Original query order indices into `phrase_terms` (used when `slop > 0`).
    ordered_indices: Vec<usize>,
    /// Expanded suffix postings lists.
    suffixes: Vec<SegmentPostings>,
    suffix_offset: usize,
    suffix_shift: u32,
    slop: u32,
    similarity_weight: Option<Bm25Weight>,
    fieldnorm_reader: FieldNormReader,
    current_doc: DocId,
    phrase_count: u32,
    suffix_pos_buf: Vec<u32>,
    suffix_positions: Vec<u32>,
    intersect_a: Vec<u32>,
    intersect_b: Vec<u32>,
}

impl ScoredPhrasePrefixScorer {
    fn new(
        phrase_postings: Vec<(usize, SegmentPostings)>,
        suffixes: Vec<SegmentPostings>,
        suffix_offset: usize,
        slop: u32,
        similarity_weight: Option<Bm25Weight>,
        fieldnorm_reader: FieldNormReader,
    ) -> Self {
        let max_offset = phrase_postings
            .iter()
            .map(|(off, _)| *off)
            .chain(std::iter::once(suffix_offset))
            .max()
            .unwrap_or(suffix_offset);

        let mut entries: Vec<(usize, TermPostingEntry)> = phrase_postings
            .into_iter()
            .enumerate()
            .map(|(orig_idx, (offset, postings))| {
                (
                    orig_idx,
                    TermPostingEntry {
                        offset,
                        shift: (max_offset - offset) as u32,
                        postings,
                        positions: Vec::with_capacity(32),
                    },
                )
            })
            .collect();

        // Sort rarest term first for fast intersection.
        entries.sort_by_key(|(_, e)| e.postings.size_hint());

        let mut ordered_indices = vec![0usize; entries.len()];
        let mut phrase_terms = Vec::with_capacity(entries.len());
        for (sorted_idx, (orig_idx, entry)) in entries.into_iter().enumerate() {
            ordered_indices[orig_idx] = sorted_idx;
            phrase_terms.push(entry);
        }

        let mut scorer = Self {
            phrase_terms,
            ordered_indices,
            suffixes,
            suffix_offset,
            suffix_shift: (max_offset - suffix_offset) as u32,
            slop,
            similarity_weight,
            fieldnorm_reader,
            current_doc: 0,
            phrase_count: 0,
            suffix_pos_buf: Vec::with_capacity(32),
            suffix_positions: Vec::with_capacity(64),
            intersect_a: Vec::with_capacity(32),
            intersect_b: Vec::with_capacity(32),
        };

        let first = scorer.find_next_match(0);
        scorer.current_doc = first;
        scorer
    }

    /// Leapfrog intersection of all required non-prefix phrase terms starting at `target`.
    fn align_phrase_terms(&mut self, mut target: DocId) -> DocId {
        loop {
            let lead_doc = {
                let lead = &mut self.phrase_terms[0].postings;
                if lead.doc() < target {
                    lead.seek(target)
                } else {
                    lead.doc()
                }
            };
            if lead_doc == TERMINATED {
                return TERMINATED;
            }
            let mut matched = true;
            for entry in &mut self.phrase_terms[1..] {
                let d = if entry.postings.doc() < lead_doc {
                    entry.postings.seek(lead_doc)
                } else {
                    entry.postings.doc()
                };
                if d == TERMINATED {
                    return TERMINATED;
                }
                if d > lead_doc {
                    target = d;
                    matched = false;
                    break;
                }
            }
            if matched {
                return lead_doc;
            }
        }
    }

    fn find_next_match(&mut self, mut target: DocId) -> DocId {
        loop {
            let candidate = self.align_phrase_terms(target);
            if candidate == TERMINATED {
                self.phrase_count = 0;
                return TERMINATED;
            }
            let count = self.count_matches_at(candidate);
            if count > 0 {
                self.phrase_count = count;
                return candidate;
            }
            target = candidate + 1;
        }
    }

    fn count_matches_at(&mut self, doc: DocId) -> u32 {
        // First gather positions from all suffix postings matching `doc`.
        self.suffix_positions.clear();
        let shift = if self.slop == 0 { self.suffix_shift } else { 0 };
        let mut matched_suffixes = 0usize;
        for suffix in &mut self.suffixes {
            let sd = if suffix.doc() < doc {
                suffix.seek(doc)
            } else {
                suffix.doc()
            };
            if sd == doc {
                matched_suffixes += 1;
                suffix.positions_with_offset(shift, &mut self.suffix_pos_buf);
                self.suffix_positions
                    .extend_from_slice(&self.suffix_pos_buf);
            }
        }
        if matched_suffixes == 0 || self.suffix_positions.is_empty() {
            return 0;
        }
        if matched_suffixes > 1 {
            self.suffix_positions.sort_unstable();
            self.suffix_positions.dedup();
        }

        if self.slop == 0 {
            // Decode shifted positions for each phrase term and intersect with suffix_positions.
            let first = &mut self.phrase_terms[0];
            first
                .postings
                .positions_with_offset(first.shift, &mut first.positions);
            intersect_sorted(
                &first.positions,
                &self.suffix_positions,
                &mut self.intersect_a,
            );
            if self.intersect_a.is_empty() {
                return 0;
            }
            for entry in &mut self.phrase_terms[1..] {
                entry
                    .postings
                    .positions_with_offset(entry.shift, &mut entry.positions);
                intersect_sorted(&self.intersect_a, &entry.positions, &mut self.intersect_b);
                std::mem::swap(&mut self.intersect_a, &mut self.intersect_b);
                if self.intersect_a.is_empty() {
                    return 0;
                }
            }
            self.intersect_a.len() as u32
        } else {
            // Sloppy phrase prefix: load raw (unshifted) positions in query order.
            for entry in &mut self.phrase_terms {
                entry
                    .postings
                    .positions_with_offset(0, &mut entry.positions);
            }
            self.count_sloppy_matches()
        }
    }

    fn count_sloppy_matches(&self) -> u32 {
        // Check ordered sloppy chains from first phrase term through trailing prefix within `slop`.
        let slop = self.slop;
        let first_entry = &self.phrase_terms[self.ordered_indices[0]];
        let base_offset = first_entry.offset;
        let mut count = 0u32;

        'outer: for &start_pos in &first_entry.positions {
            let mut prev_pos = start_pos;
            let mut prev_off = base_offset;
            let mut remaining_slop = slop;

            for &idx in &self.ordered_indices[1..] {
                let entry = &self.phrase_terms[idx];
                let expected_gap = (entry.offset - prev_off) as u32;
                let min_pos = prev_pos.saturating_add(expected_gap);
                let max_pos = min_pos.saturating_add(remaining_slop);
                let pos_idx = entry.positions.partition_point(|&p| p < min_pos);
                let Some(&found) = entry.positions.get(pos_idx) else {
                    continue 'outer;
                };
                if found > max_pos {
                    continue 'outer;
                }
                remaining_slop -= found - min_pos;
                prev_pos = found;
                prev_off = entry.offset;
            }

            let expected_gap = (self.suffix_offset - prev_off) as u32;
            let min_pos = prev_pos.saturating_add(expected_gap);
            let max_pos = min_pos.saturating_add(remaining_slop);
            let pos_idx = self.suffix_positions.partition_point(|&p| p < min_pos);
            if let Some(&found) = self.suffix_positions.get(pos_idx) {
                if found <= max_pos {
                    count += 1;
                }
            }
        }
        count
    }
}

fn intersect_sorted(a: &[u32], b: &[u32], out: &mut Vec<u32>) {
    out.clear();
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            std::cmp::Ordering::Less => i += 1,
            std::cmp::Ordering::Greater => j += 1,
            std::cmp::Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
}

impl DocSet for ScoredPhrasePrefixScorer {
    fn advance(&mut self) -> DocId {
        if self.current_doc == TERMINATED {
            return TERMINATED;
        }
        let next = self.find_next_match(self.current_doc + 1);
        self.current_doc = next;
        next
    }

    fn seek(&mut self, target: DocId) -> DocId {
        if target <= self.current_doc {
            return self.current_doc;
        }
        let next = self.find_next_match(target);
        self.current_doc = next;
        next
    }

    fn doc(&self) -> DocId {
        self.current_doc
    }

    fn size_hint(&self) -> u32 {
        self.phrase_terms
            .first()
            .map(|e| e.postings.size_hint())
            .unwrap_or(0)
    }
}

impl Scorer for ScoredPhrasePrefixScorer {
    #[inline]
    fn score(&mut self) -> Score {
        if let Some(ref bm25) = self.similarity_weight {
            let fieldnorm_id = self.fieldnorm_reader.fieldnorm_id(self.current_doc);
            bm25.score(fieldnorm_id, self.phrase_count)
        } else {
            1.0
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tantivy::collector::TopDocs;
    use tantivy::query::BoostQuery;
    use tantivy::schema::{Schema, TEXT};
    use tantivy::{doc, Index};

    fn make_index(docs: &[&str]) -> (Index, Field) {
        let mut sb = Schema::builder();
        let text = sb.add_text_field("name", TEXT);
        let schema = sb.build();
        let index = Index::create_in_ram(schema);
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        for d in docs {
            writer.add_document(doc!(text => *d)).unwrap();
        }
        writer.commit().unwrap();
        (index, text)
    }

    #[test]
    fn two_token_phrase_prefix_applies_bm25_and_boost() {
        let (index, field) = make_index(&[
            "digi power x inc",
            "algonquin power utilities",
            "powerhouse energy corp",
            "powertech systems",
            "powerplay holdings",
            "apple inc",
            "microsoft corp",
        ]);
        let searcher = index.reader().unwrap().searcher();

        let q1 = ScoredPhrasePrefixQuery::new_with_offset(vec![
            (0, Term::from_field_text(field, "digi")),
            (1, Term::from_field_text(field, "power")),
        ]);
        let hits1 = searcher
            .search(&q1, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert_eq!(hits1.len(), 1);
        let base_score = hits1[0].0;
        assert!(
            base_score > 1.0,
            "expected real BM25 score > 1.0, got {base_score}"
        );

        let q_boosted = BoostQuery::new(Box::new(q1), 2.5);
        let hits_boosted = searcher
            .search(&q_boosted, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert_eq!(hits_boosted.len(), 1);
        let boosted_score = hits_boosted[0].0;
        assert!(
            (boosted_score - base_score * 2.5).abs() < 1e-4,
            "expected boosted score {} ~= {}, got {}",
            boosted_score,
            base_score * 2.5,
            boosted_score
        );
    }

    #[test]
    fn single_token_phrase_prefix_applies_bm25_and_boost() {
        let (index, field) = make_index(&[
            "powercorp",
            "powerhouse energy corp",
            "apple inc",
            "microsoft corp",
            "amazon com",
        ]);
        let searcher = index.reader().unwrap().searcher();

        let q1 = ScoredPhrasePrefixQuery::new_with_offset(vec![(
            0,
            Term::from_field_text(field, "power"),
        )]);
        let hits1 = searcher
            .search(&q1, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert_eq!(hits1.len(), 2);
        assert!(hits1[0].0 > hits1[1].0, "shorter field should score higher");

        let q_boosted = BoostQuery::new(Box::new(q1), 3.0);
        let hits_boosted = searcher
            .search(&q_boosted, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert!((hits_boosted[0].0 - hits1[0].0 * 3.0).abs() < 1e-4);
    }

    #[test]
    fn multi_token_phrase_prefix_and_slop() {
        let (index, field) = make_index(&[
            "digi alpha powerx inc",
            "digi powerx inc",
            "digi x y powerx inc",
        ]);
        let searcher = index.reader().unwrap().searcher();

        let q0 = ScoredPhrasePrefixQuery::new_with_offset(vec![
            (0, Term::from_field_text(field, "digi")),
            (1, Term::from_field_text(field, "power")),
        ]);
        let hits0 = searcher
            .search(&q0, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert_eq!(hits0.len(), 1);

        let mut q1 = q0.clone();
        q1.set_slop(1);
        let hits1 = searcher
            .search(&q1, &TopDocs::with_limit(5).order_by_score())
            .unwrap();
        assert_eq!(hits1.len(), 2);
    }
}
