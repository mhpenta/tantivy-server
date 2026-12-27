use std::sync::Arc;

use tantivy::merge_policy::NoMergePolicy;
use tantivy::query::AllQuery;
use tantivy::schema::{DateOptions, DateTimePrecision, NumericOptions, Schema};
use tantivy::{doc, DateTime, Index, ReloadPolicy, Term};

use super::*;
use crate::search::{run_search_with_executor, ScoreMode, SortedTopDocsCollector};

#[test]
fn missing_and_failed_columns_are_opened_only_once() -> tantivy::Result<()> {
    let mut schema = Schema::builder();
    let id = schema.add_i64_field("id", NumericOptions::default().set_fast());
    let index = Index::create_in_ram(schema.build());
    let mut writer = index.writer_with_num_threads(1, 15_000_000)?;
    for i in 0..4i64 {
        writer.add_document(doc!(id => i))?;
    }
    writer.commit()?;
    let searcher = index.reader()?.searcher();
    let reader = searcher.segment_reader(0);
    let specs = [SortSpec::Field {
        name: "rank".into(),
        kind: FieldKind::I64,
        desc: true,
        missing: SortMissing::Last,
    }];
    let collector =
        FastNumericSortCollector::try_new(&specs, 2, CountMode::Exact, None, None).unwrap();
    let segment = || TypedFastSortSegment::<i64>::new(&collector, 0, reader, SortColumn::Unopened);
    let never_open: ColumnOpener<i64> = |_, _, _| panic!("unexpected column open");
    let mut missing = segment();
    missing.process_batch(&[], never_open);
    missing.process_batch(&[0], |_, _, _| Ok(None));
    missing.process_batch(&[1], never_open);
    missing.process_batch(&[2, 3], never_open);
    let fruit = missing.finish(&|_| panic!("unexpected value"))?;
    assert_eq!(fruit.total_matches, 4);
    assert_eq!(fruit.candidates.len(), 2);
    assert!(fruit
        .candidates
        .iter()
        .all(|c| c.keys == SortKeys::Single(SortValue::Missing)));

    let mut failed = segment();
    failed.process_batch(&[0], |_, _, _| {
        Err(TantivyError::InvalidArgument("failed".into()))
    });
    failed.process_batch(&[1, 2, 3], never_open);
    assert!(
        matches!(failed.finish(&|_| unreachable!()), Err(TantivyError::InvalidArgument(msg)) if msg == "failed")
    );
    Ok(())
}

#[test]
fn fast_numeric_sort_matches_general_collector_across_segments_deletes_and_missing() {
    let mut sb = Schema::builder();
    let id = sb.add_i64_field("id", NumericOptions::default().set_indexed().set_fast());
    let dt = sb.add_date_field(
        "filing_date",
        DateOptions::default()
            .set_precision(DateTimePrecision::Milliseconds)
            .set_indexed()
            .set_fast(),
    );
    let schema = sb.build();

    let index = Index::create_in_ram(schema);
    let mut writer = index.writer_with_num_threads(1, 20_000_000).unwrap();
    writer.set_merge_policy(Box::new(NoMergePolicy));

    let base_ms: i64 = 1_577_836_800_000;
    let day_ms: i64 = 86_400_000;

    // Include sparse, fully missing, and multivalued segments alongside dense ones.
    for seg in 0..6i64 {
        for i in 0..100i64 {
            let doc_id = seg * 1000 + i;
            if seg == 4 || (seg == 2 && i % 5 == 0) {
                writer.add_document(doc!(id => doc_id)).unwrap();
            } else if seg == 5 {
                writer
                    .add_document(doc!(
                        id => doc_id,
                        dt => DateTime::from_timestamp_millis(base_ms + i * day_ms),
                        dt => DateTime::from_timestamp_millis(base_ms + (2000 + i) * day_ms),
                    ))
                    .unwrap();
            } else {
                let offset = match seg {
                    0 => 1500 + (i % 40), // newest
                    1 => 100 + (i % 40),  // oldest (prunable!)
                    2 => 700 + (i % 40),  // middle with missing
                    _ => 1520 + (i % 20), // overlapping newest ties
                };
                writer
                    .add_document(doc!(
                        id => doc_id,
                        dt => DateTime::from_timestamp_millis(base_ms + offset * day_ms),
                    ))
                    .unwrap();
            }
        }
        writer.commit().unwrap();
    }
    // Delete some newest docs in segment 3.
    for i in 0..10i64 {
        writer.delete_term(Term::from_field_i64(id, 3000 + i));
    }
    writer.commit().unwrap();

    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()
        .unwrap();
    let searcher = reader.searcher();
    let cache = Arc::new(FastFieldCache::new());

    for desc in [true, false] {
        for missing in [SortMissing::Last, SortMissing::First] {
            for tth in [true, false] {
                let specs = vec![SortSpec::Field {
                    name: "filing_date".to_owned(),
                    kind: FieldKind::Date,
                    desc,
                    missing,
                }];
                let general = SortedTopDocsCollector {
                    limit: 15,
                    sort_specs: Arc::from(specs.as_slice()),
                    search_after: None,
                    scores: ScoreMode::Skip,
                    fast_field_cache: Some(Arc::clone(&cache)),
                };
                let expected =
                    run_search_with_executor(&searcher, &AllQuery, &general, None).unwrap();

                let fast = FastNumericSortCollector::try_new(
                    &specs,
                    15,
                    crate::TrackTotalHits::Enabled(tth).into(),
                    Some(Arc::clone(&cache)),
                    searcher.index().settings().sort_by_field.as_ref(),
                )
                .unwrap();
                let actual = run_search_with_executor(&searcher, &AllQuery, &fast, None).unwrap();

                if tth {
                    assert_eq!(
                        actual.total_matches, expected.total_matches,
                        "desc={desc} missing={missing:?}"
                    );
                }
                assert_eq!(actual.candidates.len(), expected.candidates.len());
                for (g, e) in actual.candidates.iter().zip(expected.candidates.iter()) {
                    assert_eq!(
                        g.addr, e.addr,
                        "addr mismatch desc={desc} missing={missing:?}"
                    );
                    assert_eq!(
                        g.keys, e.keys,
                        "key mismatch desc={desc} missing={missing:?}"
                    );
                }
            }
        }
    }
}

#[test]
fn presorted_index_early_termination_matches_general_sort() {
    use tantivy::index::{IndexSettings, IndexSortByField, Order};
    use tantivy::merge_policy::NoMergePolicy;
    use tantivy::query::AllQuery;
    use tantivy::schema::{DateOptions, DateTimePrecision, Schema, FAST, INDEXED};
    use tantivy::{doc, DateTime, Index, ReloadPolicy, Term};

    for index_order in [Order::Desc, Order::Asc] {
        let mut sb = Schema::builder();
        let id = sb.add_i64_field("id", FAST | INDEXED);
        let dt = sb.add_date_field(
            "filing_date",
            DateOptions::default()
                .set_precision(DateTimePrecision::Milliseconds)
                .set_fast()
                .set_indexed(),
        );
        let schema = sb.build();

        let index = Index::builder()
            .schema(schema)
            .settings(IndexSettings {
                sort_by_field: Some(IndexSortByField {
                    field: "filing_date".to_owned(),
                    order: index_order,
                }),
                ..Default::default()
            })
            .create_in_ram()
            .unwrap();
        let mut writer = index.writer_with_num_threads(1, 15_000_000).unwrap();
        writer.set_merge_policy(Box::new(NoMergePolicy));

        let base_ms: i64 = 1_577_836_800_000;
        let day_ms: i64 = 86_400_000;

        for seg in 0..4i64 {
            for i in 0..100i64 {
                let doc_id = seg * 1000 + i;
                if seg == 2 && i % 5 == 0 {
                    writer.add_document(doc!(id => doc_id)).unwrap();
                } else {
                    let offset = match seg {
                        0 => 1500 + (i % 40),
                        1 => 100 + (i % 40),
                        2 => 700 + (i % 40),
                        _ => 1520 + (i % 20),
                    };
                    writer
                        .add_document(doc!(
                            id => doc_id,
                            dt => DateTime::from_timestamp_millis(base_ms + offset * day_ms),
                        ))
                        .unwrap();
                }
            }
            writer.commit().unwrap();
        }
        // Delete top docs in segments 0 and 3.
        for i in 0..15i64 {
            writer.delete_term(Term::from_field_i64(id, i));
            writer.delete_term(Term::from_field_i64(id, 3000 + i));
        }
        writer.commit().unwrap();

        let reader = index
            .reader_builder()
            .reload_policy(ReloadPolicy::Manual)
            .try_into()
            .unwrap();
        let searcher = reader.searcher();
        let cache = Arc::new(FastFieldCache::new());

        for desc in [true, false] {
            for missing in [SortMissing::Last, SortMissing::First] {
                for mode in [
                    CountMode::Exact,
                    CountMode::Off,
                    CountMode::UpTo(10),
                    CountMode::UpTo(31),
                    CountMode::UpTo(10000),
                ] {
                    let specs = vec![SortSpec::Field {
                        name: "filing_date".to_owned(),
                        kind: FieldKind::Date,
                        desc,
                        missing,
                    }];
                    let general = SortedTopDocsCollector {
                        limit: 15,
                        sort_specs: Arc::from(specs.as_slice()),
                        search_after: None,
                        scores: ScoreMode::Skip,
                        fast_field_cache: Some(Arc::clone(&cache)),
                    };
                    let expected =
                        run_search_with_executor(&searcher, &AllQuery, &general, None).unwrap();

                    let fast = FastNumericSortCollector::try_new(
                        &specs,
                        15,
                        mode,
                        Some(Arc::clone(&cache)),
                        searcher.index().settings().sort_by_field.as_ref(),
                    )
                    .unwrap();
                    assert_eq!(fast.index_sorted, index_order.is_desc() == desc);

                    let actual =
                        run_search_with_executor(&searcher, &AllQuery, &fast, None).unwrap();

                    if let CountMode::UpTo(stop) = mode {
                        assert_eq!(
                            actual.total_matches.min(stop),
                            expected.total_matches.min(stop)
                        );
                    } else if mode == CountMode::Exact {
                        assert_eq!(
                            actual.total_matches, expected.total_matches,
                            "order={index_order:?} desc={desc} missing={missing:?}"
                        );
                    }
                    assert_eq!(actual.candidates.len(), expected.candidates.len());
                    for (g, e) in actual.candidates.iter().zip(expected.candidates.iter()) {
                        assert_eq!(
                            g.addr, e.addr,
                            "addr mismatch order={index_order:?} desc={desc} missing={missing:?}"
                        );
                        assert_eq!(
                            g.keys, e.keys,
                            "key mismatch order={index_order:?} desc={desc} missing={missing:?}"
                        );
                    }
                }
            }
        }
    }
}

#[test]
fn generated_numeric_top_k_matches_a_full_sort() {
    use fastrand::Rng;

    for seed in 0..512 {
        let mut rng = Rng::with_seed(seed);
        let desc = rng.bool();
        let missing_first = rng.bool();
        let missing = if missing_first {
            SortMissing::First
        } else {
            SortMissing::Last
        };
        let len = rng.u32(0..=200);
        let limit = rng.usize(0..=len as usize + 1);
        let mut rows: Vec<_> = (0..len)
            .map(|doc| {
                let key = match rng.u8(0..8) {
                    0 => None,
                    1 => Some(u64::MAX),
                    2 => Some(rng.u64(..)),
                    _ => Some(rng.u64(0..5)),
                };
                (doc, key)
            })
            .collect();
        rng.shuffle(&mut rows);
        let mut heap = RawTopK::new(limit, desc, missing);
        for &(doc, key) in &rows {
            heap.push(match key {
                Some(value) => RawEntry::present(value, doc),
                None => RawEntry::missing(doc),
            });
        }
        // Map descending keys to an ascending scale independently of the heap comparator.
        rows.sort_unstable_by_key(|&(doc, value)| {
            (
                value.is_none() != missing_first,
                value.map(|v| if desc { !v } else { v }),
                doc,
            )
        });
        let cutoff = limit
            .checked_sub(1)
            .and_then(|i| rows.get(i))
            .and_then(|row| row.1);
        assert_eq!(heap.full_present_worst(), cutoff, "seed {seed}");
        let mut expected: Vec<_> = rows.iter().take(limit).map(|r| r.0).collect();
        let mut actual: Vec<_> = heap.into_vec().into_iter().map(|r| r.doc).collect();
        expected.sort_unstable();
        actual.sort_unstable();
        assert_eq!(actual, expected, "seed {seed}");
    }
}
