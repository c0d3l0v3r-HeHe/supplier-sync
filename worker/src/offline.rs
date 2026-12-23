//! Offline modes for the trainer: the same normalising, blocking and features as the live matcher, so a model is always trained
//! and tested on exactly the numbers it will see in production. There is no second implementation in Python.
//!
//!   worker texts                  records in, {"id", "n_name", "n_addr"} out: the text the TF-IDF vocabularies are fitted on
//!   worker features <model.json>  records in (and optionally pairs), {"a", "b", "x": [12 features], "p": score} out
//!
//! A record is one JSON line: {"listing_id", "supplier", "hotel": {name, address, city, lat, lon, phone, stars}}.
//! A pair is one JSON line: {"a": id, "b": id}. Without pairs, every candidate pair is found by blocking, city by city, as the
//! workers do. "p" is only written when the model has trees (the trainer first runs it with the vocabularies alone).
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufWriter, Write};

use crate::matching::{features as pair_features, load_model, norm, predict, prep, s_of, CityIndex, Rec};

fn lines() -> impl Iterator<Item = Value> {
    std::io::stdin().lock().lines().map_while(Result::ok).filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str::<Value>(&l).expect("one JSON object per line"))
}

pub fn texts() {
    let mut out = BufWriter::new(std::io::stdout().lock());
    for v in lines() {
        let h = &v["hotel"];
        writeln!(out, "{}", json!({"id": s_of(&v["listing_id"]), "n_name": norm(&s_of(&h["name"])), "n_addr": norm(&s_of(&h["address"]))})).unwrap();
    }
}

pub fn features(model_path: &str) {
    let model = load_model(model_path);
    let scored = model.has_trees();
    let (mut recs, mut pairs): (HashMap<String, Rec>, Vec<(String, String)>) = (HashMap::new(), vec![]);
    for v in lines() {
        if v.get("a").is_some() {
            pairs.push((s_of(&v["a"]), s_of(&v["b"])));
        } else {
            let r = prep(&v, &model);
            recs.insert(r.id.clone(), r);
        }
    }
    if pairs.is_empty() {
        // blocking, city by city: every other-supplier record a worker would compare
        let mut by_city: BTreeMap<String, Vec<&Rec>> = BTreeMap::new();
        for r in recs.values() { by_city.entry(r.city.clone()).or_default().push(r); }
        let mut found: BTreeSet<(String, String)> = BTreeSet::new();
        for rs in by_city.values() {
            let mut ix = CityIndex::default();
            for r in rs { ix.add((*r).clone()); }
            for r in rs {
                for o in ix.candidates(r) { found.insert(if r.id < o { (r.id.clone(), o) } else { (o, r.id.clone()) }); }
            }
        }
        pairs = found.into_iter().collect();
    }
    let mut out = BufWriter::new(std::io::stdout().lock());
    for (a, b) in pairs {
        let (Some(ra), Some(rb)) = (recs.get(&a), recs.get(&b)) else { panic!("pair {a} {b}: record missing") };
        let x = pair_features(ra, rb);
        let mut line = json!({"a": a, "b": b, "x": x.to_vec()});
        if scored { line["p"] = json!(predict(&model, &x)); }
        writeln!(out, "{line}").unwrap();
    }
}
