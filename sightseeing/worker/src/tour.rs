//! Reads a tour as each supplier words it: which of TBO's places it visits, what is included, private or shared, standard or
//! premium access, how long it takes, when it starts, what it costs and who runs it.
//! A port of tours/matching.py (`read`, `Places`, `names_part`, `minutes`, `price`, `title`), with the same regular expressions,
//! so the hard rules mean exactly what they mean there. `tour-worker parse` prints what this reads, for the parity test.
use fancy_regex::Regex as FRegex;
use regex::Regex;
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;
use unicode_normalization::UnicodeNormalization;

use crate::matching::{ratio, s_of, token_sort_ratio};

pub const FX: [(&str, f64); 6] = [("INR", 1.0), ("USD", 85.0), ("AED", 23.1), ("THB", 2.5), ("SGD", 65.0), ("GBP", 110.0)];
const SHORT: [(&str, &str); 6] = [("mus", "museum"), ("pal", "palace"), ("tmpl", "temple"), ("intl", "international"), ("natl", "national"), ("st", "saint")];
/// What can be included, in every wording seen in the feeds (tours/matching.py CONTENT), in sorted order.
const CONTENT: [(&str, &str); 7] = [
    ("audio_guide", r"(?i)audio (guide|tour)|self-guided"), ("dinner", r"(?i)\bdinner\b"), ("guide", r"(?i)(?<!audio )(?<!self-)\bguide\b"),
    ("lunch", r"(?i)\blunch\b"), ("skip_line", r"(?i)skip-the-line|fast[- ]track|priority entrance|no waiting in line"),
    ("ticket", r"(?i)ticket|entrance fee|admission|\btkt\b"), ("transfer", r"(?i)pick-?up|drop-?off|hotel transfers?|return transport|\btrf\b")];
/// An attraction name must score 80 of 100, and 4 more than the next best.
const OK: f64 = 80.0;
const SURE_GAP: f64 = 4.0;

struct Rx { content: Vec<(&'static str, FRegex)>, not_incl: FRegex, kinds: FRegex, with: FRegex, lead: Regex, day: Regex, tail: Regex,
            private: Regex, premium: Regex, dur: Regex, tax: Regex, non_alnum: Regex }

fn rx() -> &'static Rx {
    static R: OnceLock<Rx> = OnceLock::new();
    R.get_or_init(|| Rx {
        content: CONTENT.iter().map(|(k, p)| (*k, FRegex::new(p).unwrap())).collect(),
        not_incl: FRegex::new(r"(?i)please note:[^.]*not included\.?|not included:[^.]*\.?|(audio guide|[a-z]+) not incl\b").unwrap(),
        kinds: FRegex::new(r"(?i):? (entry ticket|guided tour)\b.*$| (guided tour|entry)( tkt)?( w/ .*| premium.*)?$|( (half|full) day city tour.*)$").unwrap(),
        with: FRegex::new(r" with (?:(?!&).)*$").unwrap(),
        lead: Regex::new(r"(?i)^(visit|explore|experience|discover) ").unwrap(),
        day: Regex::new(r"(?i)^(full|half)-day city tour: ").unwrap(),
        tail: Regex::new(r"(?i) - private tour for your group only$| - premium access.*$| \(private\).*$").unwrap(),
        private: Regex::new(r"(?i)private|\bpvt\b|per group").unwrap(),
        premium: Regex::new(r"(?i)premium|vip").unwrap(),
        dur: Regex::new(r"([\d.]+)\s*(h|min)").unwrap(),
        tax: Regex::new(r"excluded \((\d+)%").unwrap(),
        non_alnum: Regex::new(r"[^a-z0-9]+").unwrap(),
    })
}

/// Python's re.sub with fancy-regex: every match replaced.
fn fsub(re: &FRegex, text: &str, by: &str) -> String { re.replace_all(text, by).into_owned() }

pub fn simple(s: &str) -> String {
    let ascii: String = s.nfkd().filter(|c| c.is_ascii()).collect();
    let low = ascii.to_lowercase().replace('\'', "");
    let spaced = rx().non_alnum.replace_all(&low, " ");
    spaced.split_whitespace().filter(|w| *w != "the").map(|w| SHORT.iter().find(|(a, _)| *a == w).map_or(w, |(_, b)| *b)).collect::<Vec<_>>().join(" ")
}

#[derive(Clone)]
pub struct Place { pub id: String, pub names: Vec<String> }

#[derive(Clone)]
pub struct City { pub simple: String, pub places: Vec<Place> }

/// TBO's places of every city, and the search for the ones a title names.
#[derive(Clone, Default)]
pub struct Places { pub by_city: BTreeMap<String, City>, pub name_of: BTreeMap<String, String> }

impl Places {
    pub fn add(&mut self, id: &str, name: &str, other: &str, city: &str) {
        let c = self.by_city.entry(simple(city)).or_insert_with(|| City { simple: simple(city), places: vec![] });
        let mut names: Vec<String> = [name, other].iter().filter(|n| !n.is_empty()).map(|n| simple(n)).collect();
        names.sort(); names.dedup();
        c.places.push(Place { id: id.to_string(), names });
        self.name_of.insert(id.to_string(), name.to_string());
    }

    /// The place this text names, or None when none is close enough or two are equally close.
    fn best(&self, text: &str, city: &City) -> (f64, Option<String>) {
        let t = simple(text);
        let cut = format!(" {}", city.simple);
        let mut forms = vec![t.clone()];
        if let Some(x) = t.strip_suffix(&cut) { forms.push(x.to_string()); }
        forms.retain(|f| !f.is_empty());
        forms.sort(); forms.dedup();
        let mut top: Vec<(f64, &str)> = city.places.iter().map(|p| {
            let s = forms.iter().flat_map(|f| p.names.iter().map(move |n| (100.0 * ratio(f, n)).max(100.0 * token_sort_ratio(f, n)))).fold(0.0, f64::max);
            (s, p.id.as_str())
        }).collect();
        top.sort_by(|a, b| b.0.total_cmp(&a.0).then(b.1.cmp(a.1)));
        if top.is_empty() || top[0].0 < OK || (top.len() > 1 && top[0].0 < 100.0 && top[0].0 - top[1].0 < SURE_GAP) { return (0.0, None); }
        (top[0].0, Some(top[0].1.to_string()))
    }

    /// Titles join places with " & ", but some places have one in their own name: try every way to cut, keep the best.
    pub fn find(&self, text: &str, city: &City) -> Vec<String> {
        let parts: Vec<&str> = text.split(" & ").collect();
        let k = parts.len();
        let mut best: (f64, Vec<String>) = (0.0, vec![]);
        for n in 0..k {                                        // number of cuts, then every set of n cuts in order, as itertools.combinations
            for cuts in combinations(1, k, n) {
                let bounds: Vec<usize> = std::iter::once(0).chain(cuts.iter().cloned()).chain(std::iter::once(k)).collect();
                let hits: Vec<(f64, Option<String>)> = bounds.windows(2).map(|w| self.best(&parts[w[0]..w[1]].join(" & "), city)).collect();
                if hits.iter().all(|h| h.1.is_some()) {
                    let low = hits.iter().map(|h| h.0).fold(f64::INFINITY, f64::min);
                    if low > best.0 { best = (low, hits.into_iter().map(|h| h.1.unwrap()).collect()); }
                }
            }
        }
        best.1
    }
}

/// itertools.combinations(range(lo, hi), n), in the same order.
fn combinations(lo: usize, hi: usize, n: usize) -> Vec<Vec<usize>> {
    if n == 0 { return vec![vec![]]; }
    let mut out = vec![];
    for i in lo..hi { for mut rest in combinations(i + 1, hi, n - 1) { rest.insert(0, i); out.push(rest); } }
    out
}

/// The title without the supplier's own words around the places.
pub fn names_part(title: &str) -> String {
    let r = rx();
    let t = r.lead.replace(title, "").into_owned();
    let t = r.day.replace(&t, "").into_owned();
    let t = r.tail.replace_all(&t, "").into_owned();
    let t = fsub(&r.kinds, &t, "");
    fsub(&r.with, &t, "")
}

pub fn minutes(t: &str) -> Option<i32> {
    let t = t.to_lowercase();
    if t.contains("half day") { return Some(240); }
    if t.contains("full day") { return Some(480); }
    let c = rx().dur.captures(&t)?;
    let v: f64 = c[1].parse().ok()?;
    Some((v * if &c[2] == "h" { 60.0 } else { 1.0 }).round_ties_even() as i32)
}

/// Total in rupees for 2 adults, taxes included (tours/matching.py price). None without a price or a known currency.
pub fn price2(t: &Value) -> Option<f64> {
    let p = t["from_price"].as_f64()?;
    let fx = FX.iter().find(|(c, _)| *c == s_of(&t["currency"]).to_uppercase())?.1;
    let mut v = p * fx * if s_of(&t["price_basis"]).to_lowercase().contains("group") { 1.0 } else { 2.0 };
    if let Some(c) = rx().tax.captures(&s_of(&t["taxes"])) { v *= 1.0 + c[1].parse::<f64>().unwrap_or(0.0) / 100.0; }
    Some((v * 100.0).round() / 100.0)
}

/// The operator's name without the words suppliers add or shorten ("Pvt Ltd", "TRS" for Tours).
pub fn operator(s: &str) -> String {
    simple(s).split_whitespace().filter(|w| !["pvt", "ltd", "private", "limited", "co"].contains(w))
        .map(|w| match w { "trs" => "tours", "trvl" => "travels", "exp" => "experiences", x => x }).collect::<Vec<_>>().join(" ")
}

fn hhmm(s: &str) -> Option<f64> {
    let (h, m) = s.trim().split_once(':')?;
    Some(h.parse::<f64>().ok()? * 60.0 + m.parse::<f64>().ok()?)
}

/// What the matcher compares, read from one supplier tour. `city` is TBO's city (the ingestor's routing), so "AGRA" and "Bombay" work.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Parsed {
    pub attractions: Vec<String>, pub inclusions: Vec<String>, pub private: bool, pub access: String, pub minutes: Option<i32>,
    pub starts: Vec<f64>, pub price2: Option<f64>, pub operator: String, pub title: String, pub names: String, pub problem: Option<String>,
}

pub fn read(tour: &Value, city: &str, places: &Places) -> Parsed {
    let r = rx();
    let (title, desc, inc_text) = (s_of(&tour["title"]), s_of(&tour["description"]), s_of(&tour["includes"]));
    let text = fsub(&r.not_incl, &format!("{title} . {}", if inc_text.is_empty() { &desc } else { &inc_text }), " ");
    let full = format!("{title} {desc} {inc_text}");
    let mut inc: BTreeSet<String> = r.content.iter().filter(|(_, re)| re.is_match(&text).unwrap_or(false)).map(|(k, _)| k.to_string()).collect();
    inc.insert("ticket".into());
    let names = names_part(&title);
    let c = places.by_city.get(&simple(city));
    let attractions = c.map(|c| places.find(&names, c)).unwrap_or_default();
    let mut starts: Vec<f64> = tour["start_times"].as_array().into_iter().flatten().filter_map(|x| hhmm(&s_of(x))).collect();
    starts.sort_by(f64::total_cmp);
    Parsed {
        problem: if c.is_none() { Some(format!("no places known in {city}")) } else if attractions.is_empty() { Some("no attraction of this city matches the title clearly".into()) } else { None },
        attractions, inclusions: inc.into_iter().collect(), minutes: minutes(&s_of(&tour["duration"])),
        private: r.private.is_match(&format!("{full} {}", s_of(&tour["price_basis"]))), access: if r.premium.is_match(&full) { "premium" } else { "standard" }.into(),
        starts, price2: price2(tour), operator: operator(&s_of(&tour["operator"])), title: simple(&title), names: simple(&names),
    }
}

impl Parsed {
    pub fn to_json(&self) -> Value {
        json!({"attractions": self.attractions, "inclusions": self.inclusions, "private": self.private, "access": self.access, "minutes": self.minutes,
               "starts": self.starts, "price2_inr": self.price2, "operator": self.operator, "problem": self.problem})
    }
}

/// TBO's own wording of a product, from what was read (tours/matching.py title).
pub fn title(p: &Parsed, places: &Places, fallback: &str) -> String {
    let mut att: Vec<&String> = p.attractions.iter().collect();
    att.sort();
    if att.is_empty() { return fallback.to_string(); }
    let inc = |k: &str| p.inclusions.iter().any(|x| x == k);
    let what = if att.len() > 1 { "Tour" } else if inc("guide") { "Guided tour" } else if inc("audio_guide") { "Entry with audio guide" } else { "Entry ticket" };
    let extra: Vec<&str> = [("skip_line", "fast-track entry"), ("transfer", "hotel transfers"), ("lunch", "lunch"), ("dinner", "dinner")]
        .iter().filter(|(c, _)| inc(c)).map(|(_, t)| *t).collect();
    let mut s = format!("{}: {what}", att.iter().map(|a| places.name_of.get(*a).cloned().unwrap_or_else(|| a.to_string())).collect::<Vec<_>>().join(" & "));
    if !extra.is_empty() {
        s += &format!(" with {}", if extra.len() > 1 { format!("{} and {}", extra[..extra.len() - 1].join(", "), extra[extra.len() - 1]) } else { extra[0].to_string() });
    }
    if p.access == "premium" { s += ", premium access"; }
    if p.private { s += " (private)"; }
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn places() -> Places {
        let mut p = Places::default();
        p.add("Q9141", "Taj Mahal", "Taj Mahal", "Agra");
        p.add("Q170495", "Agra Fort", "Red Fort of Agra", "Agra");
        p
    }

    #[test]
    fn reads_the_three_suppliers_wordings() {
        let p = places();
        let x = read(&json!({"title": "Taj Mahal: Entry Ticket with priority entrance", "includes": "skip-the-line access; admission", "description": "", "duration": "1 hour"}), "Agra", &p);
        assert_eq!(x.attractions, vec!["Q9141"]);
        assert_eq!(x.inclusions, vec!["skip_line", "ticket"]);
        assert_eq!(x.minutes, Some(60));
        let z = read(&json!({"title": "TAJ MAHAL & AGRA FORT GUIDED TOUR W/ GUIDE + LUNCH + SIC TRF", "description": "", "includes": "", "duration": "HALF DAY"}), "AGRA", &p);
        assert_eq!(z.attractions.len(), 2);
        assert_eq!(z.inclusions, vec!["guide", "lunch", "ticket", "transfer"]);
        assert_eq!(z.minutes, Some(240));
        let y = read(&json!({"title": "Explore Taj Mahal", "description": "Your ticket includes entry ticket. Not included: expert local guide. Not included: lunch at a local restaurant.",
                             "includes": "", "duration": "approx. 60 min"}), "Agra", &p);
        assert_eq!(y.inclusions, vec!["ticket"], "what is not included is not read as included");
        let a = read(&json!({"title": "Taj Mahal: Entry with audio guide", "includes": "audio guide; admission", "description": "", "duration": "1.5h"}), "Agra", &p);
        assert_eq!(a.inclusions, vec!["audio_guide", "ticket"], "an audio guide is not a guide");
        assert_eq!(a.minutes, Some(90));
    }

    #[test]
    fn names_part_drops_the_suppliers_words() {
        assert_eq!(names_part("Explore Taj Mahal with licensed guide"), "Taj Mahal");
        assert_eq!(names_part("TAJ MAHAL ENTRY W/ FAST TRACK"), "TAJ MAHAL");
        assert_eq!(names_part("Taj Mahal & Agra Fort: Guided Tour"), "Taj Mahal & Agra Fort");
    }
}
