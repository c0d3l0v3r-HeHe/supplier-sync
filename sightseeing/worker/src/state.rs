//! Everything one worker knows about one Kafka partition (its cities' tours), and the decisions made on it.
//! The same shape as worker/src/state.rs: all of it in memory, changed by one thread in message order; store.rs saves the changes
//! in one transaction with the partition's Kafka offsets.
//!
//! Matching a tour: candidates are other suppliers' tours of the same city (same place, a rare word of the title, or close by).
//! A candidate that breaks a hard rule (inclusions, private or shared, standard or premium access) is never compared. The forest
//! scores the rest: at t_high or more the tour joins that candidate's product; between t_low and t_high a person decides; below,
//! it starts a product of its own. A product has at most one tour of each supplier.
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use crate::matching::{features, predict, rec, rules_agree, s_of, CityIndex, Model};
use crate::tour::{self, Parsed, Places};

/// Two products this close in score: a person decides, instead of trusting the top one.
pub const CLOSE: f64 = 0.05;

#[derive(Clone, Default)]
pub struct Listing {
    pub sup: String, pub city: String, pub version: i32, pub pos: i64, pub job: Option<i64>, pub deleted: bool,
    pub product: Option<String>,
    pub prob: Option<f64>,                      // the score that linked it; None when it started the product or a person linked it
    pub by: Option<String>,                     // model | person | new (it started the product)
    pub data: Value,                            // {"tour": {...}, "options": [...]}
    pub parsed: Option<Parsed>,
}

#[derive(Clone, Default, PartialEq)]
pub struct Row { pub name: String, pub attractions: Vec<String>, pub inclusions: Vec<String>, pub private: bool, pub access: String, pub minutes: Option<i32> }

#[derive(Clone)]
pub struct Product { pub city: String, pub active: bool, pub members: HashMap<String, String>, pub row: Row }

#[derive(Clone)]
pub struct Plan { pub id: String, pub listing: String, pub option: String, pub sup: String, pub version: i32, pub priority: i64, pub from: String, pub to: String, pub plan: Value }

#[derive(Clone)]
pub struct Review { pub product: String, pub other: String, pub prob: f64 }

#[derive(Default)]
pub struct Dirty {
    pub listings: HashSet<String>, pub products: HashSet<String>, pub plans: HashMap<String, Plan>, pub plans_dropped: HashSet<String>,
    pub reviews: HashSet<String>, pub gone: HashSet<String>, pub jobs: HashSet<i64>, pub dead: Vec<(usize, i64, String)>,
}

pub struct Part {
    pub partition: i32, pub epoch: i64, pub offsets: [i64; 3], pub places: Places,
    pub index: HashMap<String, CityIndex>, pub listings: HashMap<String, Listing>, pub products: HashMap<String, Product>,
    pub plan_version: HashMap<String, (String, i32)>,            // plan -> (listing, version), to skip old versions
    pub reviews: HashMap<String, Vec<Review>>,                   // open reviews of each listing
    pub rejected: HashSet<(String, String)>,                     // (listing, product) pairs a person said are different
    pub next_product: u32,                                       // only this partition's worker makes TOUR-<partition>-... ids
    pub redo: Vec<String>,                                       // listings to decide again once the current message is applied
    pub d: Dirty,
}

impl Part {
    pub fn new(partition: i32, places: Places) -> Part {
        Part { partition, epoch: 0, offsets: [0; 3], places, index: HashMap::new(), listings: HashMap::new(), products: HashMap::new(),
               plan_version: HashMap::new(), reviews: HashMap::new(), rejected: HashSet::new(), next_product: 1, redo: vec![], d: Dirty::default() }
    }

    /// Read a listing again and put it in its city's index.
    pub fn index_listing(&mut self, id: &str) {
        let l = self.listings.get_mut(id).unwrap();
        let p = tour::read(&l.data["tour"], &l.city, &self.places);
        l.parsed = Some(p.clone());
        let r = rec(id, &l.sup, &l.city, &l.data["tour"], p);
        self.index.entry(l.city.clone()).or_default().add(r);
    }

    /// Apply one message. `m` = {"city", "pos", "job", "e": the supplier's event}.
    pub fn apply(&mut self, m: &Value, model: &Model) -> Result<(), &'static str> {
        let e = &m["e"];
        let (id, ver, pos, job) = (s_of(&e["listing_id"]), e["version"].as_i64().unwrap_or(0) as i32, m["pos"].as_i64().unwrap_or(0), m["job"].as_i64());
        match e["kind"].as_str().unwrap_or("") {
            "upsert" if !id.is_empty() && e["tour"]["title"].is_string() => self.upsert(m, &id, ver, pos, job, model),
            "delete" if !id.is_empty() => self.delete(&id, &s_of(&e["supplier"]), &s_of(&m["city"]), ver, pos),
            "move_out" => self.move_out(&id, ver),
            "rateplan" if e["plan_id"].is_string() && !id.is_empty() => self.rateplan(e),
            "dump_end" => self.dump_end(&s_of(&e["supplier"]), job.ok_or("no job")?, pos, model),
            "decision" => self.decision(&id, &s_of(&e["product_id"]), &s_of(&e["decision"]), model),
            _ => return Err("unknown or incomplete event"),
        }
        self.drain(model);
        Ok(())
    }

    fn upsert(&mut self, m: &Value, id: &str, ver: i32, pos: i64, job: Option<i64>, model: &Model) {
        let (e, city) = (&m["e"], s_of(&m["city"]));
        if let Some(l) = self.listings.get_mut(id) {
            if l.version >= ver {                                            // already have this version or a newer one
                if job.is_some() && !l.deleted { l.job = job; self.d.listings.insert(id.into()); }
                return;
            }
        }
        let old = self.listings.get(id).cloned();
        let mut l = old.clone().unwrap_or_default();
        l.sup = s_of(&e["supplier"]); l.city = city.clone(); l.version = ver; l.pos = l.pos.max(pos); l.deleted = false;
        l.data = json!({"tour": e["tour"], "options": e["options"]});
        if job.is_some() { l.job = job; }
        self.listings.insert(id.into(), l);
        self.d.listings.insert(id.into());
        self.index_listing(id);
        let now = &self.listings[id];
        let same = old.as_ref().is_some_and(|o| !o.deleted && o.product.is_some() && o.city == city && o.parsed == now.parsed
            && o.data["tour"]["lat"] == now.data["tour"]["lat"] && o.data["tour"]["lon"] == now.data["tour"]["lon"]);
        if same { self.d.products.insert(now.product.clone().unwrap()); } else { self.decide(id, model); }
    }

    fn delete(&mut self, id: &str, sup: &str, city: &str, ver: i32, pos: i64) {
        if self.listings.get(id).is_some_and(|l| l.version >= ver) { return; }
        let l = self.listings.entry(id.into()).or_insert_with(|| Listing { sup: sup.into(), city: city.into(), data: json!({}), ..Default::default() });
        l.version = ver; l.pos = l.pos.max(pos);
        self.bury(id);
    }

    /// Mark a listing deleted, with its rate plans. The row stays, so an older message cannot bring the tour back.
    fn bury(&mut self, id: &str) {
        let l = self.listings.get_mut(id).unwrap();
        l.deleted = true;
        let city = l.city.clone();
        self.drop_plans(id);
        let product = self.unlink(id);
        self.d.listings.insert(id.into());
        self.set_reviews(id, vec![]);
        if let Some(ix) = self.index.get_mut(&city) { ix.remove(id); }
        if let Some(h) = product { self.freed(&h); }
    }

    fn drop_plans(&mut self, id: &str) {
        self.d.plans.retain(|_, p| p.listing != id);
        self.plan_version.retain(|_, v| v.0 != id);
        self.d.plans_dropped.insert(id.into());
    }

    /// The tour now belongs to a city of another partition, whose worker takes over the row.
    fn move_out(&mut self, id: &str, ver: i32) {
        let Some(l) = self.listings.get(id) else { return };
        if l.version >= ver { return; }
        let city = l.city.clone();
        let product = self.unlink(id);
        if let Some(ix) = self.index.get_mut(&city) { ix.remove(id); }
        self.listings.remove(id);
        self.d.listings.remove(id);
        self.reviews.remove(id);
        self.d.reviews.remove(id);
        self.plan_version.retain(|_, v| v.0 != id);
        self.d.plans.retain(|_, p| p.listing != id);
        self.d.gone.insert(id.into());
        if let Some(h) = product { self.freed(&h); }
    }

    fn rateplan(&mut self, e: &Value) {
        let (lid, pid, ver) = (s_of(&e["listing_id"]), s_of(&e["plan_id"]), e["version"].as_i64().unwrap_or(0) as i32);
        if self.listings.get(&lid).is_some_and(|l| l.deleted) { return; }       // a late plan of a removed tour
        if self.plan_version.get(&pid).is_some_and(|v| v.1 >= ver) { return; }
        self.plan_version.insert(pid.clone(), (lid.clone(), ver));
        self.d.plans.insert(pid.clone(), Plan { id: pid, listing: lid, option: s_of(&e["option_id"]), sup: s_of(&e["supplier"]), version: ver,
            priority: e["priority"].as_i64().unwrap_or(0), from: s_of(&e["from"]), to: s_of(&e["to"]), plan: e["plan"].clone() });
    }

    /// The whole dump has been applied: tours of this supplier that were not in it, and have no newer live change, are gone.
    fn dump_end(&mut self, sup: &str, job: i64, dump_pos: i64, model: &Model) {
        let mut gone: Vec<String> = self.listings.iter().filter(|(_, l)| l.sup == sup && !l.deleted && l.job != Some(job) && l.pos <= dump_pos).map(|(i, _)| i.clone()).collect();
        gone.sort();
        for id in gone {
            let l = self.listings.get_mut(&id).unwrap();
            l.pos = dump_pos;
            l.version -= 1;                      // the supplier sent no delete: if the same version shows up again, it may return
            self.bury(&id);
        }
        self.redo.clear();
        self.settle(model);
        self.d.jobs.insert(job);
    }

    fn decision(&mut self, id: &str, product: &str, what: &str, model: &Model) {
        if !self.listings.get(id).is_some_and(|l| !l.deleted) || !self.products.contains_key(product) { return; }
        if what == "same" {
            let sup = self.listings[id].sup.clone();
            let other = self.products[product].members.get(&sup).filter(|o| *o != id).cloned();
            if let Some(x) = self.unlink(id) { self.freed(&x); }
            if let Some(o) = &other { self.unlink(o); }
            self.link(id, product, None, "person");
            self.set_reviews(id, vec![]);
            if let Some(o) = other { self.redo.push(o); }
        } else {
            self.rejected.insert((id.into(), product.into()));
            if self.listings[id].product.as_deref() == Some(product) { self.unlink(id); self.freed(product); }
            self.decide(id, model);
        }
    }

    fn drain(&mut self, model: &Model) {
        let mut n = 0;
        while let Some(id) = self.redo.pop() {
            n += 1;
            if n > 500 { eprintln!("redo: stopped after 500, at {id}"); self.redo.clear(); break; }
            if self.listings.get(&id).is_some_and(|l| !l.deleted) { self.decide(&id, model); }
        }
    }

    // ---------------------------------------------------------------- matching
    /// Score a listing against its candidates: link, a person decides, or a product of its own. A better-scoring listing takes a
    /// product over from a worse one of the same supplier, which is then decided again.
    pub fn decide(&mut self, first: &str, model: &Model) {
        let mut queue = VecDeque::from([first.to_string()]);
        let mut steps = 0;
        while let Some(id) = queue.pop_front() {
            steps += 1;
            if steps > 500 { eprintln!("decide: stopped after 500 steps, at {id}"); break; }
            let Some(l) = self.listings.get(&id) else { continue };
            if l.deleted || (l.by.as_deref() == Some("person") && l.product.is_some()) { continue; }      // a person linked it
            let (sup, city, current) = (l.sup.clone(), l.city.clone(), l.product.clone());
            let ix = &self.index[&city];
            let r = &ix.recs[&id];
            let (mut best, mut held): (HashMap<String, (f64, String)>, Vec<String>) = (HashMap::new(), vec![]);
            for o in ix.candidates(r, model.geo_km) {
                let other = &ix.recs[&o];
                if !rules_agree(r, other) { continue; }
                let p = predict(model, &features(r, other));
                if p < model.t_low { continue; }
                match self.listings[&o].product.clone() {
                    Some(h) if !self.rejected.contains(&(id.clone(), h.clone())) => {
                        let b = best.entry(h).or_insert((0.0, o.clone()));
                        if p > b.0 { *b = (p, o.clone()); }
                    }
                    None if p >= model.t_high => held.push(o),
                    _ => {}
                }
            }
            // a product already holding a better listing of the same supplier is not open to this one
            let mut open: Vec<(String, f64, String)> = best.into_iter().filter(|(h, (p, _))| match self.products[h].members.get(&sup) {
                Some(o) if *o != id => self.listings[o].prob.is_some_and(|q| q < *p) && self.listings[o].by.as_deref() == Some("model"),
                _ => true }).map(|(h, (p, o))| (h, p, o)).collect();
            open.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            let close = open.len() > 1 && open[0].1 >= model.t_high && open[0].1 - open[1].1 < CLOSE;
            let accept = open.first().is_some_and(|x| x.1 >= model.t_high) && !close;
            let owner = current.as_ref().is_some_and(|h| self.products[h].members.len() == 1);
            if accept {
                let (h, p, _) = open[0].clone();
                if current.as_ref() != Some(&h) {
                    let left = self.unlink(&id);
                    if let Some(o) = self.products[&h].members.get(&sup).cloned() { self.unlink(&o); queue.push_back(o); }
                    self.link(&id, &h, Some(p), "model");
                    if let Some(x) = left { self.freed(&x); }
                } else {
                    let l = self.listings.get_mut(&id).unwrap();
                    l.prob = Some(p); l.by = Some("model".into());
                    self.d.listings.insert(id.clone());
                }
                self.set_reviews(&id, vec![]);
            } else if !open.is_empty() {
                if !owner { if let Some(x) = self.unlink(&id) { self.freed(&x); } }      // unsure: linked to nothing until someone decides
                open.truncate(3);
                self.set_reviews(&id, open.into_iter().map(|(product, prob, other)| Review { product, other, prob }).collect());
            } else {
                if !owner {
                    let left = self.unlink(&id);
                    let h = self.create(&city);
                    self.link(&id, &h, None, "new");
                    if let Some(x) = left { self.freed(&x); }
                }
                self.set_reviews(&id, vec![]);
            }
            // tours that were waiting for a person may now have a clear match
            if self.listings[&id].product.is_some() { queue.extend(held.into_iter().filter(|o| self.listings[o].product.is_none())); }
        }
    }

    /// The offline merge (offline.rs): settle every city at once.
    pub fn settle_all(&mut self, model: &Model) { self.redo.clear(); self.settle(model); }

    /// After a whole dump: decide every city again as one piece, best score first, so the result depends only on the data and not
    /// on which supplier came first. Products keep their ids. (worker/src/state.rs settle, without TBO's own catalogue.)
    fn settle(&mut self, model: &Model) {
        let mut cities: Vec<String> = self.index.keys().cloned().collect();
        cities.sort();
        for city in cities {
            let ix = &self.index[&city];
            let mut pairs: BTreeSet<(&str, &str)> = BTreeSet::new();
            for r in ix.recs.values() {
                for o in ix.candidates(r, model.geo_km) {
                    let o = ix.recs.get_key_value(&o).unwrap().0.as_str();
                    if rules_agree(r, &ix.recs[o]) { pairs.insert(if r.id.as_str() < o { (&r.id, o) } else { (o, &r.id) }); }
                }
            }
            let product_of = |x: &str| self.listings[x].product.clone();
            let fixed = |x: &str, o: &str| self.listings[x].by.as_deref() == Some("person") && product_of(x).is_some() && product_of(x) == product_of(o);
            let refused = |x: &str, o: &str| product_of(o).is_some_and(|h| self.rejected.contains(&(x.to_string(), h)));
            let mut scored: Vec<(f64, &str, &str)> = pairs.into_iter().filter(|(a, b)| !refused(a, b) && !refused(b, a))
                .map(|(a, b)| (if fixed(a, b) || fixed(b, a) { 2.0 } else { predict(model, &features(&ix.recs[a], &ix.recs[b])) }, a, b))
                .filter(|x| x.0 >= model.t_low).collect();
            scored.sort_by(|x, y| y.0.total_cmp(&x.0).then((x.1, x.2).cmp(&(y.1, y.2))));
            let mut near: HashMap<&str, Vec<(&str, f64)>> = HashMap::new();
            for (p, a, b) in &scored { near.entry(a).or_default().push((b, *p)); near.entry(b).or_default().push((a, *p)); }
            let sup = |x: &str| ix.recs[x].sup.as_str();

            // 1. group, best pair first, never two tours of one supplier in a group
            let mut ids: Vec<&str> = ix.recs.keys().map(|x| x.as_str()).collect();
            ids.sort();
            let mut group: HashMap<&str, usize> = ids.iter().enumerate().map(|(i, x)| (*x, i)).collect();
            let mut members: Vec<BTreeSet<&str>> = ids.iter().map(|x| BTreeSet::from([*x])).collect();
            for (p, a, b) in &scored {
                let (x, y) = (group[a], group[b]);
                if *p < model.t_high || x == y || members[x].iter().any(|m| members[y].iter().any(|n| sup(m) == sup(n))) { continue; }
                for m in std::mem::take(&mut members[y]) { group.insert(m, x); members[x].insert(m); }
            }
            // 2. tours too close to call, or alone with a possible match: a person decides
            let mut reviews: BTreeMap<&str, Vec<(usize, f64, &str)>> = BTreeMap::new();
            let established = |g: usize, members: &Vec<BTreeSet<&str>>, x: &str| members[g].len() > 1 || members[g].iter().any(|m| *m < x);
            for x in ids.iter() {
                let g = group[x];
                let mut score: BTreeMap<usize, (f64, &str)> = BTreeMap::new();
                for (o, p) in near.get(x).into_iter().flatten() {
                    let h = group[o];
                    if reviews.contains_key(o) || (h != g && (members[h].iter().any(|m| sup(m) == sup(x)) || !established(h, &members, x))) { continue; }
                    let b = score.entry(h).or_insert((0.0, o));
                    if *p > b.0 { *b = (*p, o); }
                }
                let mut open: Vec<(usize, f64, &str)> = score.into_iter().map(|(h, (p, o))| (h, p, o)).collect();
                open.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
                let mine = open.iter().find(|o| o.0 == g).map(|o| o.1);
                let other = open.iter().find(|o| o.0 != g).map(|o| o.1);
                let unsure = match (mine, other) { (Some(m), Some(o)) => m < 1.5 && m - o < CLOSE, (None, Some(_)) => members[g].len() == 1, _ => false };
                if unsure {
                    members[g].remove(x);
                    open.truncate(3);
                    reviews.insert(x, open);
                }
            }
            // 3. give each group its product: the one most of it is in already, else a new one
            let mut taken: HashSet<String> = HashSet::new();
            let mut product: HashMap<usize, Option<String>> = HashMap::new();
            let mut order: Vec<usize> = (0..members.len()).filter(|g| !members[*g].is_empty()).collect();
            order.sort_by_key(|g| (std::cmp::Reverse(members[*g].len()), *g));
            for g in &order {
                let mut n: BTreeMap<String, usize> = BTreeMap::new();
                for m in &members[*g] { if let Some(h) = &self.listings[*m].product { if !taken.contains(h) { *n.entry(h.clone()).or_insert(0) += 1; } } }
                let h = n.into_iter().rev().max_by_key(|x| x.1).map(|x| x.0);
                if let Some(h) = &h { taken.insert(h.clone()); }
                product.insert(*g, h);
            }
            let plan: Vec<(usize, Vec<(String, Option<f64>, bool)>)> = order.iter().map(|g| (*g, members[*g].iter().map(|m| {
                let p = near.get(m).into_iter().flatten().filter(|(o, _)| group[o] == *g && !reviews.contains_key(o)).map(|x| x.1).fold(None, |a: Option<f64>, b| Some(a.map_or(b, |a| a.max(b))));
                (m.to_string(), p.filter(|p| *p < 1.5), p.is_some_and(|p| p >= 1.5)) }).collect())).collect();
            let reviews: Vec<(String, Vec<(usize, f64, String)>)> = reviews.into_iter().map(|(x, o)| (x.to_string(), o.into_iter().map(|(g, p, o)| (g, p, o.to_string())).collect())).collect();

            // 4. apply what is different: first everything that leaves a product, then everything that joins one
            let mut left: HashSet<String> = HashSet::new();
            for (id, _) in &reviews { left.extend(self.unlink(id)); }
            for (g, ms) in &plan { for (id, _, _) in ms { if self.listings[id].product.is_some() && self.listings[id].product != product[g] { left.extend(self.unlink(id)); } } }
            for (g, ms) in plan {
                let mut h = product[&g].clone();
                for (id, p, person) in ms {
                    let by = if person { "person" } else if p.is_some() { "model" } else { "new" };
                    if self.listings[&id].product.is_none() {
                        let x = h.get_or_insert_with(|| self.create(&city)).clone();
                        self.link(&id, &x, p, by);
                    } else if self.listings[&id].prob != p || self.listings[&id].by.as_deref() != Some(by) {
                        let l = self.listings.get_mut(&id).unwrap();
                        l.prob = p; l.by = Some(by.into());
                        self.d.listings.insert(id.clone());
                    }
                    self.set_reviews(&id, vec![]);
                }
                product.insert(g, h);
            }
            for (id, open) in reviews {
                let open: Vec<Review> = open.into_iter().filter_map(|(g, p, o)| product.get(&g).cloned().flatten().map(|h| Review { product: h, other: o, prob: p })).collect();
                if open.is_empty() {                                     // what it was close to is gone: a product of its own
                    let h = self.create(&city);
                    self.link(&id, &h, None, "new");
                }
                self.set_reviews(&id, open);
            }
            for h in left { self.retire(&h); }
        }
    }

    /// A tour left product h. If h is now empty it is switched off, and tours waiting for a person on h are decided again;
    /// otherwise tours near it that are alone or waiting may now belong to it.
    fn freed(&mut self, h: &str) {
        self.retire(h);
        let mut again: Vec<String> = self.reviews.iter().filter(|(_, rs)| rs.iter().any(|r| r.product == h)).map(|(i, _)| i.clone()).collect();
        if self.products[h].active {
            let city = self.products[h].city.clone();
            if let Some(ix) = self.index.get(&city) {
                for m in self.products[h].members.values() {
                    if let Some(r) = ix.recs.get(m) {
                        again.extend(ix.candidates(r, 1.0).into_iter().filter(|o| self.listings.get(o).is_some_and(|l| l.product.is_none()
                            || (l.by.as_deref() == Some("new") && self.products[l.product.as_ref().unwrap()].members.len() == 1))));
                    }
                }
            }
        }
        again.sort(); again.dedup();
        self.redo.extend(again);
    }

    /// A product that no supplier sells any more is switched off, not removed.
    fn retire(&mut self, h: &str) {
        let x = self.products.get_mut(h).unwrap();
        if x.members.is_empty() && x.active { x.active = false; self.d.products.insert(h.into()); }
    }

    fn set_reviews(&mut self, id: &str, rs: Vec<Review>) {
        let had = self.reviews.get(id).map_or(0, |v| v.len());
        if had == 0 && rs.is_empty() { return; }
        if rs.is_empty() { self.reviews.remove(id); } else { self.reviews.insert(id.into(), rs); }
        self.d.reviews.insert(id.into());
    }

    fn link(&mut self, id: &str, h: &str, prob: Option<f64>, by: &str) {
        let l = self.listings.get_mut(id).unwrap();
        l.product = Some(h.into()); l.prob = prob; l.by = Some(by.into());
        let sup = l.sup.clone();
        let x = self.products.get_mut(h).unwrap();
        x.members.insert(sup, id.into()); x.active = true;
        self.d.products.insert(h.into());
        self.d.listings.insert(id.into());
    }

    fn unlink(&mut self, id: &str) -> Option<String> {
        let l = self.listings.get_mut(id).unwrap();
        l.prob = None; l.by = None;
        let h = l.product.take()?;
        let sup = l.sup.clone();
        let x = self.products.get_mut(&h).unwrap();
        if x.members.get(&sup).map(|m| m.as_str()) == Some(id) { x.members.remove(&sup); }
        self.d.products.insert(h.clone());
        self.d.listings.insert(id.into());
        Some(h)
    }

    fn create(&mut self, city: &str) -> String {
        let h = format!("TOUR-{:02}-{:05}", self.partition, self.next_product);
        self.next_product += 1;
        self.products.insert(h.clone(), Product { city: city.into(), active: true, members: HashMap::new(), row: Row::default() });
        self.d.products.insert(h.clone());
        h
    }

    /// Before saving: what each changed product says about itself, read from its tours (the first one that names a known place).
    pub fn enrich(&mut self) {
        for h in self.d.products.iter() {
            let x = self.products.get_mut(h).unwrap();
            let mut ms: Vec<String> = x.members.values().cloned().collect();
            ms.sort();
            let Some(first) = ms.iter().find(|m| self.listings[*m].parsed.as_ref().is_some_and(|p| !p.attractions.is_empty())).or(ms.first()) else { continue };
            let l = &self.listings[first];
            let p = l.parsed.clone().unwrap_or_default();
            let mut att = p.attractions.clone();
            att.sort(); att.dedup();
            let minutes = p.minutes.or_else(|| ms.iter().find_map(|m| self.listings[m].parsed.as_ref().and_then(|q| q.minutes)));
            x.row = Row { name: tour::title(&p, &self.places, &s_of(&l.data["tour"]["title"])), attractions: att, inclusions: p.inclusions.clone(),
                          private: p.private, access: p.access.clone(), minutes };
        }
    }
}
