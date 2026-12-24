// The tour matcher: the hard rules, the 10 pair features, the random forest and the per-city blocking index.
// The string similarities and the forest are copied from worker/src/matching.rs (parity-tested there against Python).
// This is the only implementation of the features: the trainer gets its training data from `tour-worker features` (offline.rs).
use serde_json::Value;
use std::collections::{HashMap, HashSet};

use crate::tour::Parsed;

pub const N: usize = 10;
pub const FEATURES: [&str; N] = ["att_jaccard", "att_equal", "names_tset", "title_jw", "title_tsort", "minutes_diff", "start_diff_h", "price_ratio",
                                 "operator_sim", "geo_km"];
pub const CELL: f64 = 0.02;
pub const WHOLE_CITY: usize = 400;
/// Words of a title that say nothing about which tour it is.
const STOP: [&str; 24] = ["tour", "tours", "entry", "ticket", "tickets", "tkt", "guided", "guide", "with", "and", "day", "city", "visit", "explore",
                          "experience", "discover", "half", "full", "private", "skip", "line", "fast", "track", "premium"];

// ------------------------------------------------------------------ model
pub struct Tree { left: Vec<i64>, right: Vec<i64>, feature: Vec<i64>, threshold: Vec<f64>, missing_left: Vec<i64>, value: Vec<f64> }
pub struct Model { trees: Vec<Tree>, pub t_high: f64, pub t_low: f64, pub geo_km: f64 }

pub fn load_model(path: &str) -> Model { try_load_model(path).unwrap_or_else(|e| panic!("model {path}: {e}")) }

/// Read a model file written by the trainer; an error instead of a panic, so a running worker can refuse a bad file and go on.
pub fn try_load_model(path: &str) -> Result<Model, String> {
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).map_err(|e| e.to_string())?).map_err(|e| e.to_string())?;
    if v["features"].as_array().is_some_and(|f| f.len() != N || f.iter().zip(FEATURES).any(|(a, b)| a.as_str() != Some(b))) {
        return Err("made for other features".into());
    }
    let vi = |x: &Value| x.as_array().ok_or("not a list")?.iter().map(|y| y.as_i64().ok_or("not an integer")).collect::<Result<Vec<i64>, _>>();
    let vf = |x: &Value| x.as_array().ok_or("not a list")?.iter().map(|y| y.as_f64().ok_or("not a number")).collect::<Result<Vec<f64>, _>>();
    let mut trees = vec![];
    for t in v["trees"].as_array().ok_or("no trees")? {
        let tree = Tree { left: vi(&t["left"])?, right: vi(&t["right"])?, feature: vi(&t["feature"])?, threshold: vf(&t["threshold"])?,
                          missing_left: vi(&t["missing_left"])?, value: vf(&t["value"])? };
        let n = tree.left.len();
        if [tree.right.len(), tree.feature.len(), tree.threshold.len(), tree.missing_left.len(), tree.value.len()].iter().any(|k| *k != n)
            || tree.feature.iter().any(|f| *f >= N as i64) {
            return Err("a tree is inconsistent".into());
        }
        trees.push(tree);
    }
    Ok(Model { trees, t_high: v["t_high"].as_f64().ok_or("no t_high")?, t_low: v["t_low"].as_f64().ok_or("no t_low")?,
               geo_km: v["geo_km"].as_f64().unwrap_or(1.0) })
}

impl Model {
    pub fn has_trees(&self) -> bool { !self.trees.is_empty() }
}

pub fn predict(m: &Model, x: &[f64; N]) -> f64 {
    let mut s = 0.0;
    for t in &m.trees {
        let mut n = 0usize;
        while t.left[n] != -1 {
            let xv = x[t.feature[n] as usize];
            n = if xv.is_nan() {
                if t.missing_left[n] != 0 { t.left[n] as usize } else { t.right[n] as usize }
            } else if ((xv as f32) as f64) <= t.threshold[n] { t.left[n] as usize } else { t.right[n] as usize };
        }
        s += t.value[n];
    }
    if m.trees.is_empty() { 0.0 } else { s / m.trees.len() as f64 }
}

// ------------------------------------------------------------------ string similarities (from worker/src/matching.rs)
pub fn jaro_winkler(a: &[char], b: &[char]) -> f64 {
    if a.is_empty() && b.is_empty() { return 1.0; }
    if a.is_empty() || b.is_empty() { return 0.0; }
    let window = (a.len().max(b.len()) / 2).saturating_sub(1);
    let (mut am, mut bm) = (vec![false; a.len()], vec![false; b.len()]);
    let mut m = 0usize;
    for i in 0..a.len() {
        let lo = i.saturating_sub(window);
        let hi = (i + window + 1).min(b.len());
        for j in lo..hi { if !bm[j] && a[i] == b[j] { am[i] = true; bm[j] = true; m += 1; break; } }
    }
    if m == 0 { return 0.0; }
    let (mut t, mut k) = (0usize, 0usize);
    for i in 0..a.len() {
        if am[i] { while !bm[k] { k += 1; } if a[i] != b[k] { t += 1; } k += 1; }
    }
    let m = m as f64;
    let jaro = (m / a.len() as f64 + m / b.len() as f64 + (m - (t / 2) as f64) / m) / 3.0;
    let prefix = a.iter().zip(b).take(4).take_while(|(x, y)| x == y).count() as f64;
    if jaro > 0.7 { jaro + prefix * 0.1 * (1.0 - jaro) } else { jaro }
}

/// rapidfuzz's fuzz.ratio / 100: 2 x longest common subsequence / both lengths.
pub fn ratio(a: &str, b: &str) -> f64 {
    let (a, b): (Vec<char>, Vec<char>) = (a.chars().collect(), b.chars().collect());
    if a.is_empty() && b.is_empty() { return 1.0; }
    let mut prev = vec![0u16; b.len() + 1];
    let mut cur = vec![0u16; b.len() + 1];
    for &ca in &a {
        for (j, &cb) in b.iter().enumerate() { cur[j + 1] = if ca == cb { prev[j] + 1 } else { cur[j].max(prev[j + 1]) }; }
        std::mem::swap(&mut prev, &mut cur);
    }
    2.0 * prev[b.len()] as f64 / (a.len() + b.len()) as f64
}

pub fn token_sort_ratio(a: &str, b: &str) -> f64 {
    let sort = |s: &str| { let mut t: Vec<&str> = s.split_whitespace().collect(); t.sort(); t.join(" ") };
    ratio(&sort(a), &sort(b))
}

pub fn token_set_ratio(a: &str, b: &str) -> f64 {
    if a.trim().is_empty() || b.trim().is_empty() { return 0.0; }
    let ta: std::collections::BTreeSet<&str> = a.split_whitespace().collect();
    let tb: std::collections::BTreeSet<&str> = b.split_whitespace().collect();
    let sect: Vec<&str> = ta.intersection(&tb).cloned().collect();
    let ab: Vec<&str> = ta.difference(&tb).cloned().collect();
    let ba: Vec<&str> = tb.difference(&ta).cloned().collect();
    if !sect.is_empty() && (ab.is_empty() || ba.is_empty()) { return 1.0; }
    let (s, d1, d2) = (sect.join(" "), ab.join(" "), ba.join(" "));
    let join = |x: &str, y: &str| if x.is_empty() { y.to_string() } else { format!("{x} {y}") };
    let (s1, s2) = (join(&s, &d1), join(&s, &d2));
    let mut best = ratio(&s1, &s2);
    if !s.is_empty() { best = best.max(ratio(&s, &s1)).max(ratio(&s, &s2)); }
    best
}

pub fn s_of(v: &Value) -> String { match v { Value::String(s) => s.clone(), Value::Null => String::new(), x => x.to_string() } }
pub fn f_of(v: &Value) -> f64 { v.as_f64().unwrap_or(f64::NAN) }

// ------------------------------------------------------------------ records, hard rules, features
#[derive(Clone)]
pub struct Rec {
    pub id: String, pub sup: String, pub city: String, pub p: Parsed, title_c: Vec<char>, pub lat: f64, pub lon: f64,
    att: HashSet<String>, toks: HashSet<String>,
}

pub fn rec(id: &str, sup: &str, city: &str, tour: &Value, p: Parsed) -> Rec {
    let toks = p.names.split_whitespace().filter(|t| t.chars().count() > 2 && !STOP.contains(t)).map(String::from).collect();
    Rec { id: id.into(), sup: sup.into(), city: city.into(), title_c: p.title.chars().collect(), lat: f_of(&tour["lat"]), lon: f_of(&tour["lon"]),
          att: p.attractions.iter().cloned().collect(), toks, p }
}

/// What the model may never override: a tour with lunch is not the one without, a private tour is not a shared one, premium access
/// is not standard access (tours/matching.py: these are part of what makes a product).
pub fn rules_agree(a: &Rec, b: &Rec) -> bool { a.p.inclusions == b.p.inclusions && a.p.private == b.p.private && a.p.access == b.p.access }

pub fn haversine(a: &Rec, b: &Rec) -> f64 {
    if a.lat.is_nan() || b.lat.is_nan() || a.lon.is_nan() || b.lon.is_nan() { return f64::NAN; }
    let (p1, p2) = (a.lat.to_radians(), b.lat.to_radians());
    let (dp, dl) = (p2 - p1, (b.lon - a.lon).to_radians());
    let h = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * 6371.0 * h.sqrt().asin()
}

/// The 10 pair features. Missing on either side is NaN ("unknown"), never 0: suppliers often leave out the operator, the times or
/// the location, and a title may name no place TBO knows.
pub fn features(a: &Rec, b: &Rec) -> [f64; N] {
    let att = !a.att.is_empty() && !b.att.is_empty();
    let inter = a.att.intersection(&b.att).count() as f64;
    let union = a.att.union(&b.att).count() as f64;
    let starts = if a.p.starts.is_empty() || b.p.starts.is_empty() { f64::NAN } else {
        a.p.starts.iter().flat_map(|x| b.p.starts.iter().map(move |y| (x - y).abs())).fold(f64::INFINITY, f64::min) / 60.0 };
    let names = !a.p.names.is_empty() && !b.p.names.is_empty();
    [
        if att { inter / union } else { f64::NAN },
        if att { if a.att == b.att { 1.0 } else { 0.0 } } else { f64::NAN },
        if names { token_set_ratio(&a.p.names, &b.p.names) } else { f64::NAN },
        jaro_winkler(&a.title_c, &b.title_c),
        token_sort_ratio(&a.p.title, &b.p.title),
        match (a.p.minutes, b.p.minutes) { (Some(x), Some(y)) if x > 0 && y > 0 => (x as f64 / y as f64).ln().abs(), _ => f64::NAN },
        starts,
        match (a.p.price2, b.p.price2) { (Some(x), Some(y)) if x > 0.0 && y > 0.0 => (x / y).ln().abs(), _ => f64::NAN },
        if a.p.operator.is_empty() || b.p.operator.is_empty() { f64::NAN } else { token_set_ratio(&a.p.operator, &b.p.operator) },
        haversine(a, b),
    ]
}

/// One city's tours, for finding the ones worth comparing: same place, a rare word of the title in common, or close by.
#[derive(Default)]
pub struct CityIndex { pub recs: HashMap<String, Rec>, by_att: HashMap<String, HashSet<String>>, df: HashMap<String, u32>,
                       inv: HashMap<String, HashSet<String>>, grid: HashMap<(i64, i64), HashSet<String>> }

impl CityIndex {
    fn cell(lat: f64, lon: f64) -> (i64, i64) { ((lat / CELL).floor() as i64, (lon / CELL).floor() as i64) }
    pub fn add(&mut self, r: Rec) {
        if self.recs.contains_key(&r.id) { let id = r.id.clone(); self.remove(&id); }
        for a in &r.att { self.by_att.entry(a.clone()).or_default().insert(r.id.clone()); }
        for t in &r.toks { *self.df.entry(t.clone()).or_insert(0) += 1; self.inv.entry(t.clone()).or_default().insert(r.id.clone()); }
        if !r.lat.is_nan() && !r.lon.is_nan() { self.grid.entry(Self::cell(r.lat, r.lon)).or_default().insert(r.id.clone()); }
        self.recs.insert(r.id.clone(), r);
    }
    pub fn remove(&mut self, id: &str) {
        if let Some(r) = self.recs.remove(id) {
            for a in &r.att { if let Some(s) = self.by_att.get_mut(a) { s.remove(id); } }
            for t in &r.toks {
                if let Some(n) = self.df.get_mut(t) { *n -= 1; }
                if let Some(s) = self.inv.get_mut(t) { s.remove(id); }
            }
            if !r.lat.is_nan() && !r.lon.is_nan() { if let Some(s) = self.grid.get_mut(&Self::cell(r.lat, r.lon)) { s.remove(id); } }
        }
    }
    /// Other suppliers' tours worth comparing with r. A word more than 2% of the city share, or more than 50 tours, is no hint.
    /// A tour that names no place TBO knows is compared with every tour of a small city (up to WHOLE_CITY tours).
    pub fn candidates(&self, r: &Rec, geo_km: f64) -> Vec<String> {
        let limit = (0.02 * self.recs.len() as f64).min(50.0).max(3.0);
        let mut out: HashSet<String> = HashSet::new();
        if r.att.is_empty() && self.recs.len() <= WHOLE_CITY { out.extend(self.recs.keys().cloned()); }
        for a in &r.att { if let Some(s) = self.by_att.get(a) { out.extend(s.iter().cloned()); } }
        for t in &r.toks {
            if (*self.df.get(t).unwrap_or(&0) as f64) <= limit { if let Some(s) = self.inv.get(t) { out.extend(s.iter().cloned()); } }
        }
        if !r.lat.is_nan() && !r.lon.is_nan() && geo_km > 0.0 {
            let (ci, cj) = Self::cell(r.lat, r.lon);
            let ri = (geo_km / (111.0 * CELL)).ceil() as i64;
            let rj = (geo_km / (111.0 * r.lat.to_radians().cos().max(0.05) * CELL)).ceil() as i64;
            for di in -ri..=ri { for dj in -rj..=rj {
                if let Some(s) = self.grid.get(&(ci + di, cj + dj)) {
                    for o in s { if haversine(r, &self.recs[o]) <= geo_km { out.insert(o.clone()); } }
                }
            } }
        }
        out.remove(&r.id);
        let mut v: Vec<String> = out.into_iter().filter(|o| self.recs[o].sup != r.sup).collect();
        v.sort();
        v
    }
}
