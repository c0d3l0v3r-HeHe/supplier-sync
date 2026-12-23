// Normalising, the 12 similarity features, the random forest and the per-city blocking index.
// Taken unchanged from Plan 3 (system/plan3/rust_matcher), which was parity-tested against core/hotel.py.
use serde_json::Value;
use std::collections::{BTreeSet, HashMap, HashSet};

pub const GEO_KM: f64 = 2.0;
pub const CELL: f64 = 0.02;

// ------------------------------------------------------------------ normalising (Round 1 rules)
pub fn expand(t: &str) -> &str {
    match t {
        "intl" => "international", "htl" => "hotel", "res" => "residency", "rd" => "road", "st" => "street",
        "ave" => "avenue", "mg" => "marg", "ln" => "lane", "exp" => "express", "stes" => "suites", "apts" => "apartments",
        "gh" => "guest house", "prem" => "premier", "e" => "east", "w" => "west", "pl" => "place", "blvd" => "boulevard",
        "dr" => "drive", "n" => "north", "s" => "south", "ste" => "suite", "fl" => "floor", "hwy" => "highway",
        _ => t,
    }
}
pub const GENERIC: [&str; 16] = ["hotel", "the", "and", "resort", "inn", "suites", "residency", "by", "a", "of", "at",
                             "restaurant", "bar", "grill", "cafe", "kitchen"];

pub fn norm(s: &str) -> String {
    let low = s.to_lowercase().replace('&', " and ");
    let cleaned: String = low.chars().map(|c| if c.is_ascii_lowercase() || c.is_ascii_digit() || c == ' ' { c } else { ' ' }).collect();
    let expanded: Vec<&str> = cleaned.split_whitespace().map(expand).collect();
    expanded.join(" ").split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn core(n: &str, city: &HashSet<String>) -> String {
    n.split_whitespace().filter(|t| !GENERIC.contains(t) && !city.contains(*t)).collect::<Vec<_>>().join(" ")
}

pub fn phone10(p: &str) -> String {
    let d: String = p.chars().filter(|c| c.is_ascii_digit()).collect();
    if d.len() >= 8 { d[d.len() - 8..].to_string() } else { String::new() }
}

pub fn house_no(a: &str) -> String {
    a.trim_start().chars().take_while(|c| c.is_ascii_digit()).collect()
}

// ------------------------------------------------------------------ model
pub struct Tree { left: Vec<i64>, right: Vec<i64>, feature: Vec<i64>, threshold: Vec<f64>, missing_left: Vec<i64>, value: Vec<f64> }
pub struct Tfidf { vocab: HashMap<String, u32>, idf: Vec<f64> }
pub struct Model { trees: Vec<Tree>, name: Tfidf, addr: Tfidf, pub t_high: f64, pub t_low: f64 }

pub fn load_model(path: &str) -> Model {
    let v: Value = serde_json::from_str(&std::fs::read_to_string(path).expect("model json")).unwrap();
    let vi = |x: &Value| x.as_array().unwrap().iter().map(|y| y.as_i64().unwrap()).collect::<Vec<i64>>();
    let vf = |x: &Value| x.as_array().unwrap().iter().map(|y| y.as_f64().unwrap()).collect::<Vec<f64>>();
    let trees = v["trees"].as_array().unwrap().iter().map(|t| Tree {
        left: vi(&t["left"]), right: vi(&t["right"]), feature: vi(&t["feature"]), threshold: vf(&t["threshold"]),
        missing_left: vi(&t["missing_left"]), value: vf(&t["value"]) }).collect();
    let tf = |x: &Value| Tfidf {
        vocab: x["vocab"].as_object().unwrap().iter().map(|(k, i)| (k.clone(), i.as_u64().unwrap() as u32)).collect(),
        idf: vf(&x["idf"]) };
    Model { trees, name: tf(&v["tfidf_name"]), addr: tf(&v["tfidf_addr"]), t_high: v["t_high"].as_f64().unwrap(), t_low: v["t_low"].as_f64().unwrap() }
}

pub fn predict(m: &Model, x: &[f64; 12]) -> f64 {
    let mut s = 0.0;
    for t in &m.trees {
        let mut n = 0usize;
        while t.left[n] != -1 {
            let f = t.feature[n] as usize;
            let xv = x[f];
            n = if xv.is_nan() {
                if t.missing_left[n] != 0 { t.left[n] as usize } else { t.right[n] as usize }
            } else if ((xv as f32) as f64) <= t.threshold[n] { t.left[n] as usize } else { t.right[n] as usize };
        }
        s += t.value[n];
    }
    s / m.trees.len() as f64
}

// sklearn char_wb trigrams with a fixed vocabulary, tf * idf, l2-normalised (float64 like sklearn)
pub fn tfidf(tf: &Tfidf, s: &str) -> Vec<(u32, f64)> {
    let mut c: HashMap<u32, f64> = HashMap::new();
    for w in s.split_whitespace() {
        let p: Vec<char> = format!(" {w} ").chars().collect();
        let grams: Vec<String> = if p.len() < 3 { vec![p.iter().collect()] } else { (0..=p.len() - 3).map(|i| p[i..i + 3].iter().collect()).collect() };
        for g in grams {
            if let Some(&id) = tf.vocab.get(&g) { *c.entry(id).or_insert(0.0) += 1.0; }
        }
    }
    let mut v: Vec<(u32, f64)> = c.into_iter().map(|(id, n)| (id, n * tf.idf[id as usize])).collect();
    let nn = v.iter().map(|x| x.1 * x.1).sum::<f64>().sqrt();
    if nn > 0.0 { for x in v.iter_mut() { x.1 /= nn; } }
    v.sort_unstable_by_key(|x| x.0);
    v
}

pub fn dot(a: &[(u32, f64)], b: &[(u32, f64)]) -> f64 {
    let (mut i, mut j, mut s) = (0, 0, 0.0f64);
    while i < a.len() && j < b.len() {
        if a[i].0 == b[j].0 { s += a[i].1 * b[j].1; i += 1; j += 1; } else if a[i].0 < b[j].0 { i += 1 } else { j += 1 }
    }
    s
}

// ------------------------------------------------------------------ string similarities (parity-tested in Round 1)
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
    let ta: BTreeSet<&str> = a.split_whitespace().collect();
    let tb: BTreeSet<&str> = b.split_whitespace().collect();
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

// ------------------------------------------------------------------ records and blocking
#[derive(Clone)]
pub struct Rec {
    pub id: String, pub sup: String, pub city: String, pub n_name: String, name_c: Vec<char>, core_s: String, core_c: Vec<char>,
    pub n_addr: String, house: String, pub phone: String, pub lat: f64, pub lon: f64, pub stars: f64, toks: HashSet<String>,
    keys: HashSet<String>,                      // same phone, same name, or same house number and street word: compared however far apart or without a location
    vn: Vec<(u32, f64)>, va: Vec<(u32, f64)>,
}

pub fn s_of(v: &Value) -> String { match v { Value::String(s) => s.clone(), Value::Null => String::new(), x => x.to_string() } }
pub fn f_of(v: &Value) -> f64 { v.as_f64().unwrap_or(f64::NAN) }

pub fn prep(m: &Value, model: &Model) -> Rec {
    let h = &m["hotel"];
    let n_name = norm(&s_of(&h["name"]));
    let n_addr = norm(&s_of(&h["address"]));
    let city = s_of(&h["city"]);
    let ct: HashSet<String> = norm(&city).split_whitespace().map(String::from).collect();
    let core_s = core(&n_name, &ct);
    let mut toks: HashSet<String> = core_s.split_whitespace().map(String::from).collect();
    for t in n_addr.split_whitespace() {
        if !t.chars().all(|c| c.is_ascii_digit()) && t.chars().count() > 2 { toks.insert(t.to_string()); }
    }
    let (house, phone) = (house_no(&s_of(&h["address"])), phone10(&s_of(&h["phone"])));
    let mut keys: HashSet<String> = HashSet::new();
    if !phone.is_empty() { keys.insert(format!("p {phone}")); }
    if !core_s.is_empty() { keys.insert(format!("n {core_s}")); }
    // the number may follow a landmark: "Near Metro Station, 32, Station Avenue"
    for n in n_addr.split_whitespace().filter(|t| t.len() < 5 && t.chars().all(|c| c.is_ascii_digit())) {
        for t in n_addr.split_whitespace().filter(|t| t.chars().count() > 2 && !t.chars().any(|c| c.is_ascii_digit())) { keys.insert(format!("h {n} {t}")); }
    }
    Rec {
        id: s_of(&m["listing_id"]), sup: s_of(&m["supplier"]), city, name_c: n_name.chars().collect(), core_c: core_s.chars().collect(),
        vn: tfidf(&model.name, &n_name), va: tfidf(&model.addr, &n_addr), house, phone, lat: f_of(&h["lat"]), lon: f_of(&h["lon"]), stars: f_of(&h["stars"]),
        n_name, core_s, n_addr, toks, keys,
    }
}

pub fn haversine(a: &Rec, b: &Rec) -> f64 {
    if a.lat.is_nan() || b.lat.is_nan() { return f64::NAN; }
    let (p1, p2) = (a.lat.to_radians(), b.lat.to_radians());
    let (dp, dl) = (p2 - p1, (b.lon - a.lon).to_radians());
    let h = (dp / 2.0).sin().powi(2) + p1.cos() * p2.cos() * (dl / 2.0).sin().powi(2);
    2.0 * 6371.0 * h.sqrt().asin()
}

pub fn same(x: &str, y: &str) -> f64 { if x.is_empty() || y.is_empty() { f64::NAN } else if x == y { 1.0 } else { 0.0 } }

pub fn features(a: &Rec, b: &Rec) -> [f64; 12] {
    let both = !a.core_s.is_empty() && !b.core_s.is_empty();
    [
        jaro_winkler(&a.name_c, &b.name_c),
        token_sort_ratio(&a.n_name, &b.n_name),
        token_set_ratio(&a.n_name, &b.n_name),
        dot(&a.vn, &b.vn),
        if both { jaro_winkler(&a.core_c, &b.core_c) } else { f64::NAN },
        if both { token_set_ratio(&a.core_s, &b.core_s) } else { f64::NAN },
        token_set_ratio(&a.n_addr, &b.n_addr),
        dot(&a.va, &b.va),
        same(&a.house, &b.house),
        haversine(a, b),
        same(&a.phone, &b.phone),
        if a.stars.is_nan() || b.stars.is_nan() { f64::NAN } else { (a.stars - b.stars).abs() },
    ]
}

#[derive(Default)]
pub struct CityIndex { pub recs: HashMap<String, Rec>, df: HashMap<String, u32>, inv: HashMap<String, HashSet<String>>, by_key: HashMap<String, HashSet<String>>, grid: HashMap<(i64, i64), HashSet<String>> }

impl CityIndex {
    pub fn cell(lat: f64, lon: f64) -> (i64, i64) { ((lat / CELL).floor() as i64, (lon / CELL).floor() as i64) }
    pub fn add(&mut self, r: Rec) {
        if self.recs.contains_key(&r.id) { let id = r.id.clone(); self.remove(&id); }
        for t in &r.toks { *self.df.entry(t.clone()).or_insert(0) += 1; self.inv.entry(t.clone()).or_default().insert(r.id.clone()); }
        for k in &r.keys { self.by_key.entry(k.clone()).or_default().insert(r.id.clone()); }
        if !r.lat.is_nan() { self.grid.entry(Self::cell(r.lat, r.lon)).or_default().insert(r.id.clone()); }
        self.recs.insert(r.id.clone(), r);
    }
    pub fn remove(&mut self, id: &str) {
        if let Some(r) = self.recs.remove(id) {
            for t in &r.toks {
                if let Some(n) = self.df.get_mut(t) { *n -= 1; }
                if let Some(s) = self.inv.get_mut(t) { s.remove(id); }
            }
            for k in &r.keys { if let Some(s) = self.by_key.get_mut(k) { s.remove(id); } }
            if !r.lat.is_nan() { if let Some(s) = self.grid.get_mut(&Self::cell(r.lat, r.lon)) { s.remove(id); } }
        }
    }
    pub fn candidates(&self, r: &Rec) -> Vec<String> {
        let limit = (3.0f64).max(0.02 * self.recs.len() as f64);
        let mut out: HashSet<String> = HashSet::new();
        for t in &r.toks {
            if (*self.df.get(t).unwrap_or(&0) as f64) <= limit {
                if let Some(s) = self.inv.get(t) { out.extend(s.iter().cloned()); }
            }
        }
        for k in &r.keys { if let Some(s) = self.by_key.get(k) { out.extend(s.iter().cloned()); } }
        if !r.lat.is_nan() {
            let (ci, cj) = Self::cell(r.lat, r.lon);
            let coslat = r.lat.to_radians().cos();
            let ri = (GEO_KM / (111.0 * CELL)).ceil() as i64;
            let rj = (GEO_KM / (111.0 * coslat.max(0.05) * CELL)).ceil() as i64;
            for di in -ri..=ri {
                for dj in -rj..=rj {
                    if let Some(s) = self.grid.get(&(ci + di, cj + dj)) {
                        for oid in s {
                            let o = &self.recs[oid];
                            // mean latitude of the pair, so the distance is the same from either side
                            let dlat = (o.lat - r.lat).abs() * 111.0;
                            let dlon = (o.lon - r.lon).abs() * 111.0 * ((o.lat + r.lat) / 2.0).to_radians().cos();
                            if dlat.hypot(dlon) <= GEO_KM { out.insert(oid.clone()); }
                        }
                    }
                }
            }
        }
        out.remove(&r.id);
        out.into_iter().filter(|o| self.recs[o].sup != r.sup).collect()
    }
}

