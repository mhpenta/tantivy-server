use std::collections::{BTreeMap, HashMap};

use serde_json::{json, Map, Value};

use super::{sub_aggs, terms};

/// Merge ES-formatted aggregation maps produced across multiple indexes/aliases.
pub fn merge_multi_index_aggs(
    per_index: Vec<Map<String, Value>>,
    aggs_raw: &Map<String, Value>,
) -> Map<String, Value> {
    if per_index.is_empty() {
        return Map::new();
    }
    if per_index.len() == 1 {
        return per_index.into_iter().next().unwrap();
    }

    let mut out = Map::new();
    for (name, def) in aggs_raw {
        let Some(def_obj) = def.as_object() else {
            continue;
        };
        let vals: Vec<&Value> = per_index.iter().filter_map(|m| m.get(name)).collect();
        if vals.is_empty() {
            continue;
        }
        let merged = merge_single_agg(def_obj, &vals);
        out.insert(name.clone(), merged);
    }
    out
}

fn merge_single_agg(def_obj: &Map<String, Value>, vals: &[&Value]) -> Value {
    if def_obj.contains_key("terms") {
        let size = def_obj
            .get("terms")
            .and_then(|v| v.get("size"))
            .and_then(|v| v.as_u64())
            .unwrap_or(10) as usize;
        let mut counts: HashMap<String, (Value, u64)> = HashMap::new();
        let mut sum_other = 0u64;
        for v in vals {
            sum_other += v
                .get("sum_other_doc_count")
                .and_then(|x| x.as_u64())
                .unwrap_or(0);
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                for b in buckets {
                    if let (Some(k), Some(c)) =
                        (b.get("key"), b.get("doc_count").and_then(|x| x.as_u64()))
                    {
                        let ks = k.to_string();
                        counts
                            .entry(ks)
                            .and_modify(|e| e.1 += c)
                            .or_insert_with(|| (k.clone(), c));
                    }
                }
            }
        }
        let mut sorted: Vec<_> = counts.into_iter().collect();
        sorted.sort_by(|(ka, (_, a)), (kb, (_, b))| b.cmp(a).then_with(|| ka.cmp(kb)));
        sum_other += terms::truncate(&mut sorted, size, |(_, (_, count))| *count);
        let buckets: Vec<Value> = sorted
            .into_iter()
            .map(|(_, (k, c))| json!({ "key": k, "doc_count": c }))
            .collect();
        return terms::response(buckets, sum_other, 0);
    }

    if def_obj.contains_key("date_histogram") {
        let mut by_key: BTreeMap<i64, (String, u64)> = BTreeMap::new();
        for v in vals {
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                for b in buckets {
                    if let (Some(k), Some(c)) = (
                        b.get("key").and_then(|x| x.as_i64()),
                        b.get("doc_count").and_then(|x| x.as_u64()),
                    ) {
                        let ks = b
                            .get("key_as_string")
                            .and_then(|x| x.as_str())
                            .unwrap_or("")
                            .to_string();
                        by_key.entry(k).and_modify(|e| e.1 += c).or_insert((ks, c));
                    }
                }
            }
        }
        let buckets: Vec<Value> = by_key
            .into_iter()
            .map(|(k, (ks, c))| json!({ "key_as_string": ks, "key": k, "doc_count": c }))
            .collect();
        return json!({ "buckets": buckets });
    }

    if def_obj.contains_key("date_range") {
        let mut merged_buckets: Vec<Map<String, Value>> = Vec::new();
        for (idx, v) in vals.iter().enumerate() {
            if let Some(buckets) = v.get("buckets").and_then(|x| x.as_array()) {
                if idx == 0 {
                    for b in buckets {
                        if let Some(m) = b.as_object() {
                            merged_buckets.push(m.clone());
                        }
                    }
                } else {
                    for (bi, b) in buckets.iter().enumerate() {
                        if let (Some(dst), Some(c)) = (
                            merged_buckets.get_mut(bi),
                            b.get("doc_count").and_then(|x| x.as_u64()),
                        ) {
                            let prev = dst.get("doc_count").and_then(|x| x.as_u64()).unwrap_or(0);
                            dst.insert("doc_count".into(), json!(prev + c));
                        }
                    }
                }
            }
        }
        return json!({
            "buckets": merged_buckets.into_iter().map(Value::Object).collect::<Vec<_>>()
        });
    }

    if def_obj.contains_key("value_count") || def_obj.contains_key("cardinality") {
        let total: u64 = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_u64()))
            .sum();
        return json!({ "value": total });
    }

    if def_obj.contains_key("sum") {
        let total: f64 = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .sum();
        return json!({ "value": total });
    }

    if def_obj.contains_key("min") {
        let min_v = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .reduce(f64::min);
        return json!({ "value": min_v });
    }

    if def_obj.contains_key("max") {
        let max_v = vals
            .iter()
            .filter_map(|v| v.get("value").and_then(|x| x.as_f64()))
            .reduce(f64::max);
        return json!({ "value": max_v });
    }

    if def_obj.contains_key("filter") {
        let doc_count: u64 = vals
            .iter()
            .filter_map(|v| v.get("doc_count").and_then(|x| x.as_u64()))
            .sum();
        let mut out = Map::new();
        out.insert("doc_count".into(), json!(doc_count));
        if let Some(subs) = sub_aggs(def_obj) {
            let sub_maps: Vec<Map<String, Value>> =
                vals.iter().filter_map(|v| v.as_object().cloned()).collect();
            out.extend(merge_multi_index_aggs(sub_maps, subs));
        }
        return Value::Object(out);
    }

    vals[0].clone()
}
