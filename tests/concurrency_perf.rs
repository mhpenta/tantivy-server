use std::sync::Arc;
use std::time::Instant;

use serde_json::{json, Value};
use tantivy::collector::{Count, TopDocs};
use tantivy::query::{
    BooleanQuery, ConstScoreQuery, Occur, PhraseQuery, Query, RangeQuery, TermQuery,
};
use tantivy::schema::IndexRecordOption;
use tantivy::Term;
use tantivy_server::config::{DataConfig, WriterConfig};
use tantivy_server::engine::index::BulkAction;
use tantivy_server::engine::query::compile_es_query_with_cache;
use tantivy_server::engine::writer::RefreshPolicy;
use tantivy_server::engine::{CreateIndexRequest, Engine};
use tempfile::TempDir;

const COMPANY_IDS: &[i64] = &[
    2488, 1108524, 858877, 320193, 1467858, 1513761, 1724965, 1776985, 1692819, 19617, 1655888,
    1705696, 1766363, 1612042, 1889539, 1651308, 789019, 1018724, 1652044, 1045810, 200406, 78003,
    21344, 66740, 50863,
];

const WORDS: &[&str] = &[
    "revenue",
    "margin",
    "inventory",
    "tariff",
    "supply",
    "chain",
    "customer",
    "backlog",
    "pricing",
    "demand",
    "competition",
    "litigation",
    "impairment",
    "goodwill",
    "lease",
    "debt",
    "covenant",
    "liquidity",
    "dividend",
    "repurchase",
    "acquisition",
    "restructuring",
    "severance",
    "clinical",
    "patent",
    "guidance",
    "inflation",
    "currency",
    "energy",
    "fuel",
    "semiconductor",
    "cloud",
];

const PHRASES: &[&str] = &[
    "supply chain",
    "goodwill impairment",
    "clinical trial",
    "share repurchase",
    "credit facility",
    "gross margin",
    "foreign currency",
    "data center",
    "operating lease",
    "cost of revenue",
];

/// Simple deterministic PRNG (xorshift64*) so tests are 100% reproducible without extra crates.
struct Rng(u64);

impl Rng {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        self.0 = x;
        x.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }

    fn usize(&mut self, bound: usize) -> usize {
        (self.next_u64() as usize) % bound
    }

    fn f64(&mut self) -> f64 {
        ((self.next_u64() >> 11) as f64) / ((1u64 << 53) as f64)
    }
}

async fn build_multi_segment_reports_engine(
    num_batches: usize,
    docs_per_batch: usize,
) -> (TempDir, Arc<Engine>) {
    let dir = TempDir::new().unwrap();
    let engine = Arc::new(
        Engine::open(
            DataConfig {
                dir: dir.path().to_string_lossy().to_string(),
                ..Default::default()
            },
            WriterConfig {
                heap_mb: 64,
                num_threads: 2,
                commit_interval_ms: 500,
                group_commit_window_ms: 5,
            },
        )
        .unwrap(),
    );

    engine
        .create_index(
            "reports",
            CreateIndexRequest {
                settings: None,
                mappings: Some(json!({
                    "properties": {
                        "company_id": { "type": "long" },
                        "report_date": { "type": "date" },
                        "report_id": { "type": "long", "doc_values": false },
                        "seq": { "type": "long", "doc_values": false },
                        "start_idx": { "type": "long" },
                        "text_content": { "type": "text" }
                    }
                })),
                aliases: None,
            },
        )
        .await
        .unwrap();

    let managed = engine.get_index("reports").await.unwrap();
    let mut rng = Rng::new(0x00C0_FFEE_2026);
    let mut doc_seq = 0usize;

    // Commit multiple batches chronologically so we get multiple segments where early segments
    // hold older reports (2017..2021) and later segments hold newer reports (2022..2025),
    // with piecewise-constant `company_id` and `report_date` runs (triggering BlockwiseLinear).
    for batch in 0..num_batches {
        let mut actions = Vec::with_capacity(docs_per_batch);
        let year_base = 2017 + (batch * 8) / num_batches;
        for i in 0..docs_per_batch {
            // Runs of 24 chunks per report (same company_id & report_date).
            let report_num = i / 24;
            let chunk_in_report = i % 24;
            let company_id = COMPANY_IDS[(report_num + batch * 3) % COMPANY_IDS.len()];
            let year = (year_base + (report_num % 2)).min(2025);
            let month = 1 + ((report_num + batch) % 12);
            let day = 1 + ((report_num * 3) % 28);
            let report_date = format!("{year:04}-{month:02}-{day:02}T00:00:00Z");

            // Compose realistic passage text with 5 words + 1 phrase.
            let mut text = String::with_capacity(140);
            for _ in 0..5 {
                if !text.is_empty() {
                    text.push(' ');
                }
                text.push_str(WORDS[rng.usize(WORDS.len())]);
            }
            if chunk_in_report % 3 == 0 {
                text.push(' ');
                text.push_str(PHRASES[rng.usize(PHRASES.len())]);
            }
            text.push_str(" quarterly report disclosure.");

            doc_seq += 1;
            actions.push(BulkAction::Index {
                id: format!("f{batch}_{report_num}-{chunk_in_report}-{doc_seq}"),
                source: json!({
                    "company_id": company_id,
                    "report_date": report_date,
                    "report_id": (batch * 10_000 + report_num) as i64,
                    "seq": 1i64,
                    "start_idx": (chunk_in_report * 800) as i64,
                    "text_content": text,
                }),
            });
        }
        managed.bulk(actions, RefreshPolicy::WaitFor).await.unwrap();
    }

    (dir, engine)
}

#[derive(Clone)]
struct GeneratedQuery {
    all_company: bool,
    company_id: Option<i64>,
    gte: String,
    lte: String,
    sorted_desc: bool,
    body: Value,
}

fn generate_workload(seed: u64, count: usize) -> Vec<GeneratedQuery> {
    let mut rng = Rng::new(seed);
    let mut out = Vec::with_capacity(count);
    for _ in 0..count {
        let gte_year = 2017 + rng.usize(8); // 2017..=2024
        let lte_day = 1 + rng.usize(28);
        let gte = format!("{gte_year:04}-01-01");
        let lte = format!("2099-12-{lte_day:02}");
        let all_company = rng.f64() < 0.15;
        let mut filters = vec![json!({
            "range": { "report_date": { "gte": gte, "lte": lte } }
        })];
        let company_id = if !all_company {
            let c = COMPANY_IDS[rng.usize(COMPANY_IDS.len())];
            filters.push(json!({ "term": { "company_id": c } }));
            Some(c)
        } else {
            None
        };

        let kind = rng.f64();
        let must = if kind < 0.35 {
            json!({ "match_phrase": { "text_content": PHRASES[rng.usize(PHRASES.len())] } })
        } else if kind < 0.70 {
            let w1 = WORDS[rng.usize(WORDS.len())];
            let w2 = WORDS[rng.usize(WORDS.len())];
            let w3 = WORDS[rng.usize(WORDS.len())];
            json!({ "match": { "text_content": format!("{w1} {w2} {w3}") } })
        } else {
            let w1 = WORDS[rng.usize(WORDS.len())];
            let w2 = WORDS[rng.usize(WORDS.len())];
            json!({
                "match": {
                    "text_content": {
                        "query": format!("{w1} {w2}"),
                        "operator": "and"
                    }
                }
            })
        };

        let sorted_desc = rng.f64() < 0.40;
        let mut body = json!({
            "size": 10,
            "track_total_hits": true,
            "_source": ["company_id", "report_date"],
            "highlight": { "fields": { "text_content": {} } },
            "query": {
                "bool": {
                    "filter": filters,
                    "must": [must]
                }
            }
        });
        if sorted_desc {
            body["sort"] = json!([{ "report_date": { "order": "desc" } }]);
        }

        out.push(GeneratedQuery {
            all_company,
            company_id,
            gte,
            lte,
            sorted_desc,
            body,
        });
    }
    out
}

fn percentile_us(sorted: &[u128], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64) * p).min((sorted.len() - 1) as f64) as usize;
    sorted[idx] as f64 / 1_000.0
}

async fn run_concurrent_level(
    engine: &Arc<Engine>,
    queries: &Arc<Vec<GeneratedQuery>>,
    concurrency: usize,
    total_queries: usize,
) -> (Vec<u128>, Vec<u128>, Vec<u128>, f64) {
    let next_idx = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let started = Instant::now();
    let mut handles = Vec::with_capacity(concurrency);

    for _ in 0..concurrency {
        let eng = Arc::clone(engine);
        let qs = Arc::clone(queries);
        let idx = Arc::clone(&next_idx);
        handles.push(tokio::spawn(async move {
            let mut local_latencies_us: Vec<(bool, u128)> = Vec::new();
            loop {
                let i = idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                if i >= total_queries {
                    break;
                }
                let q = &qs[i % qs.len()];
                let t0 = Instant::now();
                let resp = eng
                    .search_es(&["reports".to_string()], &q.body)
                    .await
                    .expect("search should succeed");
                local_latencies_us.push((q.all_company, t0.elapsed().as_micros()));

                // Verify filter & sort correctness on every single concurrent response.
                let hits = resp["hits"]["hits"].as_array().unwrap();
                let mut prev_date: Option<&str> = None;
                for h in hits {
                    let src = &h["_source"];
                    if let Some(expected_company_id) = q.company_id {
                        assert_eq!(
                            src["company_id"].as_i64(),
                            Some(expected_company_id),
                            "company_id filter violation"
                        );
                    }
                    let dt = src["report_date"].as_str().unwrap();
                    let day = &dt[..10];
                    assert!(
                        day >= q.gte.as_str() && day <= q.lte.as_str(),
                        "date range violation: {day} not in {}..={}",
                        q.gte,
                        q.lte
                    );
                    if q.sorted_desc {
                        if let Some(prev) = prev_date {
                            assert!(prev >= dt, "sort order violation: {prev} < {dt}");
                        }
                        prev_date = Some(dt);
                    }
                    let hl = h["highlight"]["text_content"].as_array().unwrap();
                    assert!(
                        !hl.is_empty() && hl.iter().any(|f| f.as_str().unwrap().contains("<em>")),
                        "expected highlight fragment"
                    );
                }
            }
            local_latencies_us
        }));
    }

    let mut all_us = Vec::with_capacity(total_queries);
    let mut single_us = Vec::with_capacity(total_queries);
    let mut allco_us = Vec::with_capacity(total_queries / 4);
    for h in handles {
        for (is_allco, us) in h.await.unwrap() {
            all_us.push(us);
            if is_allco {
                allco_us.push(us);
            } else {
                single_us.push(us);
            }
        }
    }
    let elapsed_secs = started.elapsed().as_secs_f64();
    all_us.sort_unstable();
    single_us.sort_unstable();
    allco_us.sort_unstable();
    let qps = (all_us.len() as f64) / elapsed_secs.max(1e-6);
    (all_us, single_us, allco_us, qps)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_mixed_workload_scales_and_preserves_correctness() {
    let (_dir, engine) = build_multi_segment_reports_engine(6, 4_000).await;
    let managed = engine.get_index("reports").await.unwrap();
    let (searcher, _, _) = managed.searcher_index_and_cache().await.unwrap();
    let num_segments = searcher.segment_readers().len();
    assert!(
        num_segments >= 4,
        "expected multi-segment index, got {num_segments} segments"
    );

    // Warm up FastFieldCache once across all segments (date range + sort).
    let warmup_q = json!({
        "size": 5,
        "sort": [{ "report_date": { "order": "desc" } }],
        "query": {
            "bool": {
                "filter": [{ "range": { "report_date": { "gte": "2017-01-01", "lte": "2099-12-31" } } }],
                "must": [{ "match": { "text_content": "revenue" } }]
            }
        }
    });
    engine
        .search_es(&["reports".to_string()], &warmup_q)
        .await
        .unwrap();

    // Verify filter-order invariance: [range, term] == [term, range].
    let q_range_first = json!({
        "size": 10,
        "track_total_hits": true,
        "_source": ["company_id", "report_date"],
        "query": {
            "bool": {
                "filter": [
                    { "range": { "report_date": { "gte": "2021-01-01", "lte": "2099-12-05" } } },
                    { "term": { "company_id": 1766363 } }
                ],
                "must": [{ "match": { "text_content": "clinical severance fuel" } }]
            }
        }
    });
    let q_term_first = json!({
        "size": 10,
        "track_total_hits": true,
        "_source": ["company_id", "report_date"],
        "query": {
            "bool": {
                "filter": [
                    { "term": { "company_id": 1766363 } },
                    { "range": { "report_date": { "gte": "2021-01-01", "lte": "2099-12-05" } } }
                ],
                "must": [{ "match": { "text_content": "clinical severance fuel" } }]
            }
        }
    });
    let r1 = engine
        .search_es(&["reports".to_string()], &q_range_first)
        .await
        .unwrap();
    let r2 = engine
        .search_es(&["reports".to_string()], &q_term_first)
        .await
        .unwrap();
    assert_eq!(r1["hits"]["total"], r2["hits"]["total"]);
    let ids1: Vec<&str> = r1["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    let ids2: Vec<&str> = r2["hits"]["hits"]
        .as_array()
        .unwrap()
        .iter()
        .map(|h| h["_id"].as_str().unwrap())
        .collect();
    assert_eq!(ids1, ids2);

    let (hits_before, misses_before, _) = managed.fast_field_cache_stats().await.unwrap();
    let workload = Arc::new(generate_workload(1008, 240));

    let (lat_c1, s_c1, a_c1, qps_c1) = run_concurrent_level(&engine, &workload, 1, 120).await;
    let (lat_c4, s_c4, a_c4, qps_c4) = run_concurrent_level(&engine, &workload, 4, 240).await;
    let (lat_c8, s_c8, a_c8, qps_c8) = run_concurrent_level(&engine, &workload, 8, 320).await;

    let (hits_after, misses_after, _) = managed.fast_field_cache_stats().await.unwrap();

    eprintln!(
        "concurrency perf (docs=24000, segments={num_segments}):\n\
         c=1: all p50={:.2}ms p95={:.2}ms | single-co p95={:.2}ms | all-co p95={:.2}ms | qps={:.1}\n\
         c=4: all p50={:.2}ms p95={:.2}ms | single-co p95={:.2}ms | all-co p95={:.2}ms | qps={:.1}\n\
         c=8: all p50={:.2}ms p95={:.2}ms | single-co p95={:.2}ms | all-co p95={:.2}ms | qps={:.1}\n\
         FastFieldCache delta: hits={} misses={}",
        percentile_us(&lat_c1, 0.50),
        percentile_us(&lat_c1, 0.95),
        percentile_us(&s_c1, 0.95),
        percentile_us(&a_c1, 0.95),
        qps_c1,
        percentile_us(&lat_c4, 0.50),
        percentile_us(&lat_c4, 0.95),
        percentile_us(&s_c4, 0.95),
        percentile_us(&a_c4, 0.95),
        qps_c4,
        percentile_us(&lat_c8, 0.50),
        percentile_us(&lat_c8, 0.95),
        percentile_us(&s_c8, 0.95),
        percentile_us(&a_c8, 0.95),
        qps_c8,
        hits_after - hits_before,
        misses_after - misses_before,
    );

    // Zero new FastFieldCache misses across 680 randomized range+sort queries!
    assert_eq!(
        misses_after, misses_before,
        "range/sort queries should reuse FastFieldCache without re-opening columns"
    );
    assert!(
        hits_after > hits_before + 600,
        "expected FastFieldCache hits to grow with queries"
    );

    // Concurrency must scale throughput (no global lock / serialization bottleneck).
    let best_concurrent_qps = qps_c4.max(qps_c8);
    assert!(
        best_concurrent_qps > qps_c1 * 1.25,
        "expected concurrent throughput ({best_concurrent_qps:.1} q/s) to scale over c=1 ({qps_c1:.1} q/s)"
    );

    // Tail latency should stay well within reasonable bounds even at concurrency 8.
    let p95_c8_ms = percentile_us(&lat_c8, 0.95);
    assert!(
        p95_c8_ms < 500.0,
        "c=8 p95 latency unexpectedly high: {p95_c8_ms:.2} ms"
    );

    engine.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn optimized_query_matches_native_tantivy_parity() {
    let (_dir, engine) = build_multi_segment_reports_engine(5, 1_500).await;
    let managed = engine.get_index("reports").await.unwrap();
    let (searcher, index, cache) = managed.searcher_index_and_cache().await.unwrap();

    let company_id_field = managed.schema.field_handle("company_id").unwrap();
    let date_field = managed.schema.field_handle("report_date").unwrap();
    let text_field = managed.schema.field_handle("text_content").unwrap();

    let mut rng = Rng::new(42);
    for i in 0..40 {
        let gte_year = 2018 + rng.usize(6);
        let gte_str = format!("{gte_year:04}-01-01");
        let lte_str = "2024-06-15".to_string();
        let gte_dt = tantivy_server::engine::schema::parse_date_str(&gte_str, false).unwrap();
        let lte_dt = tantivy_server::engine::schema::parse_date_str(&lte_str, true).unwrap();

        let single_co = i % 4 != 0;
        let company_id = COMPANY_IDS[rng.usize(COMPANY_IDS.len())];
        let w1 = WORDS[rng.usize(WORDS.len())];
        let w2 = WORDS[rng.usize(WORDS.len())];
        let w3 = WORDS[rng.usize(WORDS.len())];

        let mut filters = vec![json!({
            "range": { "report_date": { "gte": gte_str, "lte": lte_str } }
        })];
        let mut native_clauses: Vec<(Occur, Box<dyn Query>)> = vec![(
            Occur::Must,
            Box::new(ConstScoreQuery::new(
                Box::new(RangeQuery::new(
                    std::ops::Bound::Included(Term::from_field_date(date_field, gte_dt)),
                    std::ops::Bound::Included(Term::from_field_date(date_field, lte_dt)),
                )),
                0.0,
            )),
        )];

        if single_co {
            filters.push(json!({ "term": { "company_id": company_id } }));
            native_clauses.push((
                Occur::Must,
                Box::new(ConstScoreQuery::new(
                    Box::new(TermQuery::new(
                        Term::from_field_i64(company_id_field, company_id),
                        IndexRecordOption::Basic,
                    )),
                    0.0,
                )),
            ));
        }

        let (must_json, native_text): (Value, Box<dyn Query>) = match i % 3 {
            0 => (
                json!({ "match": { "text_content": format!("{w1} {w2} {w3}") } }),
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text_field, w1),
                            IndexRecordOption::WithFreqs,
                        )),
                    ),
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text_field, w2),
                            IndexRecordOption::WithFreqs,
                        )),
                    ),
                    (
                        Occur::Should,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text_field, w3),
                            IndexRecordOption::WithFreqs,
                        )),
                    ),
                ])),
            ),
            1 => (
                json!({ "match": { "text_content": { "query": format!("{w1} {w2}"), "operator": "and" } } }),
                Box::new(BooleanQuery::new(vec![
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text_field, w1),
                            IndexRecordOption::WithFreqs,
                        )),
                    ),
                    (
                        Occur::Must,
                        Box::new(TermQuery::new(
                            Term::from_field_text(text_field, w2),
                            IndexRecordOption::WithFreqs,
                        )),
                    ),
                ])),
            ),
            _ => {
                let ph = PHRASES[rng.usize(PHRASES.len())];
                let terms: Vec<(usize, Term)> = ph
                    .split_whitespace()
                    .enumerate()
                    .map(|(p, t)| (p, Term::from_field_text(text_field, t)))
                    .collect();
                (
                    json!({ "match_phrase": { "text_content": ph } }),
                    Box::new(PhraseQuery::new_with_offset(terms)),
                )
            }
        };
        native_clauses.push((Occur::Must, native_text));

        let es_query = json!({
            "bool": {
                "filter": filters,
                "must": [must_json]
            }
        });
        let compiled = compile_es_query_with_cache(
            &es_query,
            &managed.schema,
            &index,
            Some(Arc::clone(&cache)),
        )
        .unwrap();
        let native_query = BooleanQuery::new(native_clauses);

        let (opt_top, opt_cnt) = searcher
            .search(
                &*compiled.query,
                &(TopDocs::with_limit(10).order_by_score(), Count),
            )
            .unwrap();
        let (nat_top, nat_cnt) = searcher
            .search(
                &native_query,
                &(TopDocs::with_limit(10).order_by_score(), Count),
            )
            .unwrap();

        assert_eq!(opt_cnt, nat_cnt, "count mismatch on query {i}: {es_query}");
        assert_eq!(opt_top.len(), nat_top.len());
        for ((os, oa), (ns, na)) in opt_top.iter().zip(nat_top.iter()) {
            assert_eq!(oa, na, "doc addr mismatch on query {i}");
            assert!(
                (os - ns).abs() < 1e-4,
                "score mismatch on query {i}: {os} vs {ns}"
            );
        }
    }

    engine.shutdown().await;
}

// cargo test --release --test concurrency_perf benchmark_aggregations -- --ignored --nocapture
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "release benchmark for the aggregation collectors"]
async fn benchmark_aggregations() {
    let (_dir, engine) = build_multi_segment_reports_engine(6, 4_000).await;
    let names = ["reports".to_owned()];
    for (name, aggs, repeats) in [
        (
            "terms",
            json!({"companies":{"terms":{"field":"company_id","size":10,"order":{"_count":"desc"}}}}),
            250,
        ),
        (
            "dates",
            json!({
                "months":{"date_histogram":{"field":"report_date","calendar_interval":"month",
                    "extended_bounds":{"min":"2017-01-01","max":"2025-12-31"},"format":"yyyy-MM"}},
                "periods":{"date_range":{"field":"report_date","ranges":[{"to":"2022-01-01"},{"from":"2022-01-01"}]}}
            }),
            75,
        ),
        (
            "stored",
            json!({"company":{
                "filter":{"term":{"company_id":2488}},
                "aggs":{"chunks":{"stats":{"field":"seq"}},"documents":{"terms":{"field":"report_id","size":10}}}
            }}),
            50,
        ),
        (
            "top_hits",
            json!({
                "positions":{"stats":{"field":"start_idx"}},
                "recent":{"top_hits":{"from":1,"size":3,"sort":[{"report_date":"desc"}],"_source":["company_id"]}}
            }),
            150,
        ),
    ] {
        let body = json!({"size":0,"aggs":aggs});
        let expected = engine.search_es(&names, &body).await.unwrap();
        assert_eq!(expected["hits"]["total"]["value"], 24_000);
        let start = Instant::now();
        for _ in 0..repeats {
            let response = engine.search_es(&names, &body).await.unwrap();
            assert_eq!(response["aggregations"], expected["aggregations"]);
        }
        eprintln!("{name} search_ns={}", start.elapsed().as_nanos() / repeats);
    }
    engine.shutdown().await;
}
