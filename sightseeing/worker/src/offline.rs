//! Offline modes for the trainer and the tests: the same reading, rules, blocking and features as the live matcher, so a model is
//! always trained and tested on exactly the numbers it will see in production. There is no second implementation in Python.
//!
//!   tour-worker parse                   what the worker reads in each tour: {"id", "parsed": {attractions, inclusions, ...}}
//!   tour-worker features <model.json>   {"a", "b", "x": [10 features], "p": score} for every pair the worker would score
//!   tour-worker merge <model.json>      all the tours merged in memory as the workers would: {"id", "product", "by", "prob", "reviews"}
//!
//! Input, one JSON object per line: {"place": {"attraction_id", "name", "other_name", "city"}} for TBO's places, then the tours
//! {"listing_id", "supplier", "city": TBO's city, "tour": {...}, "options": [...]}, and optionally pairs {"a": id, "b": id}.
//! Without pairs, `features` finds them by blocking, city by city, and keeps those the hard rules allow. With pairs, each is
//! written with "rules": whether the hard rules allow it. "p" is only written when the model has trees.
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io::{BufRead, BufWriter, Write};

use crate::matching::{features as pair_features, load_model, predict, rec, rules_agree, s_of, CityIndex, Model, Rec};
use crate::state::Part;
use crate::tour::{read, Places};

struct Input { places: Places, recs: Vec<Value>, pairs: Vec<(String, String)> }

fn input() -> Input {
    let mut x = Input { places: Places::default(), recs: vec![], pairs: vec![] };
    for l in std::io::stdin().lock().lines().map_while(Result::ok).filter(|l| !l.trim().is_empty()) {
        let v: Value = serde_json::from_str(&l).expect("one JSON object per line");
        if let Some(p) = v.get("place") {
            x.places.add(&s_of(&p["attraction_id"]), &s_of(&p["name"]), &s_of(&p["other_name"]), &s_of(&p["city"]));
        } else if v.get("a").is_some() {
            x.pairs.push((s_of(&v["a"]), s_of(&v["b"])));
        } else {
            x.recs.push(v);
        }
    }
    x
}

fn recs_of(x: &Input) -> HashMap<String, Rec> {
    x.recs.iter().map(|v| {
        let id = s_of(&v["listing_id"]);
        (id.clone(), rec(&id, &s_of(&v["supplier"]), &s_of(&v["city"]), &v["tour"], read(&v["tour"], &s_of(&v["city"]), &x.places)))
    }).collect()
}

pub fn parse() {
    let x = input();
    let mut out = BufWriter::new(std::io::stdout().lock());
    for v in &x.recs {
        writeln!(out, "{}", json!({"id": s_of(&v["listing_id"]), "parsed": read(&v["tour"], &s_of(&v["city"]), &x.places).to_json()})).unwrap();
    }
}

pub fn features(model_path: &str) {
    let model = load_model(model_path);
    let x = input();
    let recs = recs_of(&x);
    let mut pairs: Vec<(String, String, bool)> = x.pairs.iter().map(|(a, b)| {
        let (Some(ra), Some(rb)) = (recs.get(a), recs.get(b)) else { panic!("pair {a} {b}: record missing") };
        (a.clone(), b.clone(), rules_agree(ra, rb))
    }).collect();
    if x.pairs.is_empty() {
        let mut by_city: BTreeMap<&str, Vec<&Rec>> = BTreeMap::new();
        for r in recs.values() { by_city.entry(&r.city).or_default().push(r); }
        let mut found: BTreeSet<(String, String)> = BTreeSet::new();
        for rs in by_city.values() {
            let mut ix = CityIndex::default();
            for r in rs { ix.add((*r).clone()); }
            for r in rs {
                for o in ix.candidates(r, model.geo_km) {
                    if rules_agree(r, &recs[&o]) { found.insert(if r.id < o { (r.id.clone(), o) } else { (o, r.id.clone()) }); }
                }
            }
        }
        pairs = found.into_iter().map(|(a, b)| (a, b, true)).collect();
    }
    let scored = model.has_trees();
    let mut out = BufWriter::new(std::io::stdout().lock());
    for (a, b, ok) in pairs {
        let f = pair_features(&recs[&a], &recs[&b]);
        let mut line = json!({"a": a, "b": b, "x": f.to_vec(), "rules": ok});
        if scored { line["p"] = json!(predict(&model, &f)); }
        writeln!(out, "{line}").unwrap();
    }
}

/// Every tour merged in memory, one after another and then settled city by city, as the workers do after a whole dump.
pub fn merge(model_path: &str) {
    let model: Model = load_model(model_path);
    let x = input();
    let mut part = Part::new(0, x.places.clone());
    let mut ids = vec![];
    for (i, v) in x.recs.iter().enumerate() {
        let m = json!({"city": v["city"], "pos": i, "job": 1, "e": {"kind": "upsert", "listing_id": v["listing_id"], "supplier": v["supplier"], "version": 1,
                                                                    "tour": v["tour"], "options": v["options"]}});
        part.apply(&m, &model).expect("a tour");
        ids.push(s_of(&v["listing_id"]));
    }
    part.settle_all(&model);
    let mut out = BufWriter::new(std::io::stdout().lock());
    for id in ids {
        let l = &part.listings[&id];
        let rs: Vec<Value> = part.reviews.get(&id).into_iter().flatten().map(|r| json!({"product": r.product, "other": r.other, "prob": r.prob})).collect();
        writeln!(out, "{}", json!({"id": id, "product": l.product, "by": l.by, "prob": l.prob, "reviews": rs})).unwrap();
    }
}
