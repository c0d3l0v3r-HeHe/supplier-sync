//! Everything one worker knows about one Kafka partition (its cities), and the decisions made on it.
//! All of it is in memory and is changed by one thread, in message order; store.rs saves the changes in one transaction.
use serde_json::{json, Value};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};

use crate::convert::{self, parse_room, room_name, room_score, Offer, Room};
use crate::matching::{features, prep, predict, s_of, CityIndex, Model, Rec};

pub const TBO: &str = "TBO";
/// Two hotels this close in score: a person decides, instead of trusting the top one.
pub const CLOSE: f64 = 0.05;

#[derive(Clone, Default)]
pub struct Listing {
    pub sup: String, pub city: String, pub version: i32, pub pos: i64, pub job: Option<i64>, pub deleted: bool,
    pub hotel: Option<String>,
    pub prob: Option<f64>,                      // None on a linked listing: the hotel was created from it, or a person linked it
    pub data: Value,                            // {hotel, rooms, photos, amenities}
    pub room_map: HashMap<String, String>,      // supplier room -> TBO room type
}

#[derive(Clone)]
pub struct RoomType { pub id: String, pub name: String, pub occ: Option<i32>, pub size: Option<f64>, pub source: String, pub parsed: Room }

#[derive(Clone)]
pub struct Hotel {
    pub city: String, pub merged: bool, pub active: bool, pub rooms: Vec<RoomType>,
    pub data: Value,                            // a catalogue hotel: TBO's own values, never changed
    pub shown: Value,                           // with the gaps filled from suppliers; this is what is saved
    pub members: HashMap<String, String>,       // supplier -> its listing: at most one each
}

#[derive(Default)]
pub struct Dirty {
    pub listings: HashSet<String>, pub hotels: HashSet<String>, pub remapped: HashSet<String>, pub photos: HashSet<String>,
    pub reviews: HashMap<String, Vec<(String, f64)>>, pub offers: HashMap<String, Offer>, pub offer_rooms_deleted: HashSet<String>,
    pub room_types_deleted: Vec<String>, pub gone: HashSet<String>, pub jobs: HashSet<i64>, pub dead: Vec<(usize, i64, String)>,
}

pub struct Part {
    pub partition: i32, pub epoch: i64, pub offsets: [i64; 3],
    pub index: HashMap<String, CityIndex>, pub listings: HashMap<String, Listing>, pub hotels: HashMap<String, Hotel>,
    pub room_of: HashMap<String, String>,       // supplier room -> listing
    pub rejected: HashSet<(String, String)>,    // (listing, hotel) pairs a person said are different
    pub next_hotel: u32,                        // only this partition's worker creates TBO-M<partition>-... ids, so they cannot collide
    pub d: Dirty,
}

fn rooms_of(l: &Listing) -> Vec<(String, &Value)> {
    l.data["rooms"].as_array().map(|a| a.iter().map(|r| (s_of(&r["room_listing_id"]), r)).collect()).unwrap_or_default()
}

pub fn rec_of(id: &str, sup: &str, city: &str, hotel: &Value, model: &Model) -> Rec {
    let mut h = hotel.clone();
    h["city"] = json!(city);                    // TBO's spelling, whatever the supplier wrote
    prep(&json!({"listing_id": id, "supplier": sup, "hotel": h}), model)
}

/// The fields the matcher looks at. If none changed, the decision cannot change either.
fn same_for_matching(a: &Rec, b: &Rec) -> bool {
    let eq = |x: f64, y: f64| x == y || (x.is_nan() && y.is_nan());
    a.city == b.city && a.n_name == b.n_name && a.n_addr == b.n_addr && a.phone == b.phone && eq(a.lat, b.lat) && eq(a.lon, b.lon) && eq(a.stars, b.stars)
}

impl Part {
    /// Apply one message. `m` = {"city", "pos", "job", "e": the supplier's event}.
    pub fn apply(&mut self, m: &Value, model: &Model) -> Result<(), &'static str> {
        let e = &m["e"];
        let (id, ver, pos, job) = (s_of(&e["listing_id"]), e["version"].as_i64().unwrap_or(0) as i32, m["pos"].as_i64().unwrap_or(0), m["job"].as_i64());
        match e["kind"].as_str().unwrap_or("") {
            "upsert" if !id.is_empty() && e["hotel"]["name"].is_string() => self.upsert(m, &id, ver, pos, job, model),
            "delete" if !id.is_empty() => self.delete(&id, &s_of(&e["supplier"]), &s_of(&m["city"]), ver, pos, model),
            "move_out" => self.move_out(&id, ver, model),
            "rate" if e["offer_id"].is_string() => self.rate(e),
            "dump_end" => self.dump_end(&s_of(&e["supplier"]), job.ok_or("no job")?, pos, model),
            "decision" => self.decision(&id, &s_of(&e["tbo_hotel_id"]), &s_of(&e["decision"]), model),
            _ => return Err("unknown or incomplete event"),
        }
        Ok(())
    }

    fn upsert(&mut self, m: &Value, id: &str, ver: i32, pos: i64, job: Option<i64>, model: &Model) {
        let (e, city) = (&m["e"], s_of(&m["city"]));
        let data = json!({"hotel": e["hotel"], "rooms": e["rooms"], "photos": e["photos"], "amenities": e["amenities"]});
        if let Some(l) = self.listings.get_mut(id) {
            let remapped = job.is_some() && l.version == ver && !l.deleted && l.data != data;       // same version, read with a changed schema mapping
            if l.version >= ver && !remapped {                                   // already have this version or a newer one
                if job.is_some() && !l.deleted { l.job = job; self.d.listings.insert(id.into()); }
                if l.deleted && l.data["rooms"].is_null() {         // deleted before we ever saw it: learn its rooms, so late prices are dropped
                    l.data = data;
                    self.d.listings.insert(id.into());
                    let rooms: Vec<String> = rooms_of(&self.listings[id]).into_iter().map(|x| x.0).collect();
                    for r in rooms { self.room_of.insert(r, id.into()); }
                }
                return;
            }
        }
        let old = self.listings.get(id).cloned();
        let rec = rec_of(id, &s_of(&e["supplier"]), &city, &e["hotel"], model);
        let unchanged = old.as_ref().is_some_and(|o| !o.deleted && o.hotel.is_some())
            && self.index.get(&city).and_then(|ix| ix.recs.get(id)).is_some_and(|r| same_for_matching(r, &rec));
        let mut l = old.clone().unwrap_or_default();
        l.sup = rec.sup.clone(); l.city = city.clone(); l.version = ver; l.pos = l.pos.max(pos); l.deleted = false; l.data = data;
        if job.is_some() { l.job = job; }
        let (rooms_changed, photos_changed) = match &old { Some(o) => (o.data["rooms"] != l.data["rooms"], o.data["photos"] != l.data["photos"]), None => (true, true) };
        let hotel = l.hotel.clone();
        self.listings.insert(id.into(), l);
        self.d.listings.insert(id.into());
        if rooms_changed {
            if let Some(o) = &old {
                let now: HashSet<String> = rooms_of(&self.listings[id]).into_iter().map(|x| x.0).collect();
                for (r, _) in rooms_of(o) { if !now.contains(&r) { self.room_of.remove(&r); self.drop_offers(&r); } }
            }
            let rooms: Vec<String> = rooms_of(&self.listings[id]).into_iter().map(|x| x.0).collect();
            for r in rooms { self.d.offer_rooms_deleted.remove(&r); self.room_of.insert(r, id.into()); }
        }
        self.index.entry(city).or_default().add(rec);
        if unchanged {
            let h = hotel.unwrap();
            if rooms_changed { self.map_rooms(id); }
            if photos_changed { self.d.photos.insert(h.clone()); }
            self.d.hotels.insert(h);
        } else {
            self.decide(id, model);
            if rooms_changed { self.map_rooms(id); }
            if let Some(h) = self.listings[id].hotel.clone() {
                if photos_changed { self.d.photos.insert(h.clone()); }
                self.d.hotels.insert(h);
            }
        }
    }

    fn delete(&mut self, id: &str, sup: &str, city: &str, ver: i32, pos: i64, model: &Model) {
        if self.listings.get(id).is_some_and(|l| l.version >= ver) { return; }
        let l = self.listings.entry(id.into()).or_insert_with(|| Listing { sup: sup.into(), city: city.into(), data: json!({}), ..Default::default() });
        l.version = ver; l.pos = l.pos.max(pos);
        self.bury(id, model);
    }

    /// Mark a listing deleted. The row stays, so an older message cannot bring the hotel back.
    fn bury(&mut self, id: &str, model: &Model) {
        let l = self.listings.get_mut(id).unwrap();
        l.deleted = true;
        let (city, rooms): (String, Vec<String>) = (l.city.clone(), rooms_of(l).into_iter().map(|x| x.0).collect());
        for r in rooms { self.drop_offers(&r); }
        let hotel = self.unlink(id);
        self.d.listings.insert(id.into());
        self.d.reviews.insert(id.into(), vec![]);
        if let Some(ix) = self.index.get_mut(&city) { ix.remove(id); }
        if let Some(h) = hotel { self.freed(&h, model); }
    }

    fn drop_offers(&mut self, room: &str) {
        self.d.offers.retain(|_, o| o.room != room);
        self.d.offer_rooms_deleted.insert(room.into());
    }

    /// The listing now belongs to a city of another partition, whose worker takes over the row.
    fn move_out(&mut self, id: &str, ver: i32, model: &Model) {
        let Some(l) = self.listings.get(id) else { return };
        if l.version >= ver { return; }
        let city = l.city.clone();
        for (r, _) in rooms_of(&self.listings[id].clone()) { self.room_of.remove(&r); }
        let hotel = self.unlink(id);
        if let Some(ix) = self.index.get_mut(&city) { ix.remove(id); }
        self.listings.remove(id);
        for s in [&mut self.d.listings, &mut self.d.remapped] { s.remove(id); }
        self.d.reviews.remove(id);
        self.d.gone.insert(id.into());
        if let Some(h) = hotel { self.freed(&h, model); }
    }

    fn rate(&mut self, e: &Value) {
        let o = convert::offer(e);
        if let Some(l) = self.room_of.get(&o.room).and_then(|l| self.listings.get(l)) { if l.deleted { return; } }
        if self.d.offers.get(&o.id).is_some_and(|x| x.version >= o.version) { return; }
        self.d.offers.insert(o.id.clone(), o);
    }

    /// The whole dump has been applied: hotels of this supplier that were not in it, and have no newer live change, are gone.
    fn dump_end(&mut self, sup: &str, job: i64, dump_pos: i64, model: &Model) {
        let gone: Vec<String> = self.listings.iter().filter(|(_, l)| l.sup == sup && !l.deleted && l.job != Some(job) && l.pos <= dump_pos).map(|(i, _)| i.clone()).collect();
        for id in gone {
            let l = self.listings.get_mut(&id).unwrap();
            l.pos = dump_pos;
            l.version -= 1;                      // the supplier sent no delete: if the same version shows up again, it may return
            self.bury(&id, model);
        }
        self.settle(model);
        self.d.jobs.insert(job);
    }

    fn decision(&mut self, id: &str, hotel: &str, what: &str, model: &Model) {
        if !self.listings.get(id).is_some_and(|l| !l.deleted) || !self.hotels.contains_key(hotel) { return; }
        if what == "same" {
            let sup = self.listings[id].sup.clone();
            let other = self.hotels[hotel].members.get(&sup).filter(|o| *o != id).cloned();
            if let Some(x) = self.unlink(id) { self.retire(&x); }
            if let Some(o) = &other { self.unlink(o); }
            self.link(id, hotel, None);
            self.d.reviews.insert(id.into(), vec![]);
            if let Some(o) = other { self.decide(&o, model); }
        } else {
            self.rejected.insert((id.into(), hotel.into()));
            if self.listings[id].hotel.as_deref() == Some(hotel) { self.unlink(id); self.retire(hotel); }
            self.decide(id, model);
        }
    }

    // ---------------------------------------------------------------- matching
    /// Block, score, then link to the best hotel, create a new one, or hold for review.
    /// A better-scoring listing takes a hotel over from a worse one of the same supplier, which is then decided again, so the
    /// result does not depend on which arrived first.
    pub fn decide(&mut self, first: &str, model: &Model) {
        let mut queue = VecDeque::from([first.to_string()]);
        let mut steps = 0;
        while let Some(id) = queue.pop_front() {
            steps += 1;
            if steps > 500 { eprintln!("decide: stopped after 500 steps, at {id}"); break; }
            let Some(l) = self.listings.get(&id) else { continue };
            if l.deleted { continue; }
            let (sup, city, current, prob) = (l.sup.clone(), l.city.clone(), l.hotel.clone(), l.prob);
            let ix = &self.index[&city];
            let rec = &ix.recs[&id];
            let (mut best, mut held): (HashMap<String, f64>, Vec<String>) = (HashMap::new(), vec![]);
            for o in ix.candidates(rec) {
                let other = &ix.recs[&o];
                let p = predict(model, &features(rec, other));
                if p < model.t_low { continue; }
                let h = if other.sup == TBO { Some(o.clone()) } else { self.listings[&o].hotel.clone() };
                match h {
                    Some(h) if !self.rejected.contains(&(id.clone(), h.clone())) => { let b = best.entry(h).or_insert(0.0); *b = b.max(p); }
                    None if p >= model.t_high => held.push(o),
                    _ => {}
                }
            }
            // a hotel already holding a better listing of the same supplier is not available
            let mut open: Vec<(String, f64)> = best.into_iter().filter(|(h, p)| match self.hotels[h].members.get(&sup) {
                Some(o) if *o != id => self.listings[o].prob.is_some_and(|q| q < *p),
                _ => true }).collect();
            open.sort_by(|a, b| b.1.total_cmp(&a.1).then(a.0.cmp(&b.0)));
            let close = open.len() > 1 && open[0].1 >= model.t_high && open[0].1 - open[1].1 < CLOSE;
            let accept = open.first().is_some_and(|x| x.1 >= model.t_high) && !close;
            let by_person = current.is_some() && prob.is_none() && !self.hotels[current.as_ref().unwrap()].merged;
            let owner = current.as_ref().is_some_and(|h| self.hotels[h].merged && self.hotels[h].members.len() == 1);
            if by_person { continue; }
            if accept {
                let (h, p) = open[0].clone();
                if current.as_ref() != Some(&h) {
                    let left = self.unlink(&id);
                    if let Some(o) = self.hotels[&h].members.get(&sup).cloned() { self.unlink(&o); queue.push_back(o); }
                    self.link(&id, &h, Some(p));
                    if let Some(x) = left { self.retire(&x); }
                } else { self.listings.get_mut(&id).unwrap().prob = Some(p); }
                self.d.reviews.insert(id.clone(), vec![]);
            } else if !open.is_empty() {
                if !owner { if let Some(x) = self.unlink(&id) { self.retire(&x); } }        // unsure: linked to nothing until someone decides
                open.truncate(3);
                self.d.reviews.insert(id.clone(), open);
            } else {
                if !owner {
                    if let Some(x) = self.unlink(&id) { self.retire(&x); }
                    let h = self.create(&id);
                    self.link(&id, &h, None);
                }
                self.d.reviews.insert(id.clone(), vec![]);
            }
            self.d.listings.insert(id.clone());
            // listings that were waiting for a decision may now have a clear match
            if self.listings[&id].hotel.is_some() { queue.extend(held.into_iter().filter(|o| self.listings[o].hotel.is_none())); }
        }
    }

    /// After a whole database: decide every city again as one piece, best score first. One by one, a few look-alike hotels depend on
    /// which supplier came first; this way the result depends only on the data. Hotels keep their ids.
    fn settle(&mut self, model: &Model) {
        let cities: Vec<String> = self.index.keys().cloned().collect();
        for city in cities {
            let ix = &self.index[&city];
            let mut pairs: BTreeSet<(&str, &str)> = BTreeSet::new();
            for r in ix.recs.values() {
                for o in ix.candidates(r) { let o = ix.recs.get_key_value(&o).unwrap().0.as_str(); pairs.insert(if r.id.as_str() < o { (&r.id, o) } else { (o, &r.id) }); }
            }
            let is_tbo = |x: &str| ix.recs[x].sup == TBO;
            let hotel_of = |x: &str| if is_tbo(x) { Some(x.to_string()) } else { self.listings[x].hotel.clone() };
            let fixed = |x: &str, h: &str| !is_tbo(x) && self.listings[x].prob.is_none() && self.listings[x].hotel.as_deref() == Some(h);     // linked by a person
            let refused = |x: &str, o: &str| !is_tbo(x) && hotel_of(o).is_some_and(|h| self.rejected.contains(&(x.to_string(), h)));
            let mut scored: Vec<(f64, &str, &str)> = pairs.into_iter().filter(|(a, b)| !refused(a, b) && !refused(b, a))
                .map(|(a, b)| (if fixed(a, b) || fixed(b, a) { 2.0 } else { predict(model, &features(&ix.recs[a], &ix.recs[b])) }, a, b)).filter(|x| x.0 >= model.t_low).collect();
            scored.sort_by(|x, y| y.0.total_cmp(&x.0).then((x.1, x.2).cmp(&(y.1, y.2))));
            let mut near: HashMap<&str, Vec<(&str, f64)>> = HashMap::new();
            for (p, a, b) in &scored { near.entry(a).or_default().push((b, *p)); near.entry(b).or_default().push((a, *p)); }

            // 1. group, best pair first, never two records of one supplier (or two TBO hotels) in a group
            let mut ids: Vec<&str> = ix.recs.keys().map(|x| x.as_str()).collect();
            ids.sort();
            let mut group: HashMap<&str, usize> = ids.iter().enumerate().map(|(i, x)| (*x, i)).collect();
            let mut members: Vec<BTreeSet<&str>> = ids.iter().map(|x| BTreeSet::from([*x])).collect();
            for (p, a, b) in &scored {
                let (x, y) = (group[a], group[b]);
                if *p < model.t_high || x == y || members[x].iter().any(|m| members[y].iter().any(|n| ix.recs[*m].sup == ix.recs[*n].sup)) { continue; }
                for m in std::mem::take(&mut members[y]) { group.insert(m, x); members[x].insert(m); }
            }
            // 2. listings too close to call, or alone with a possible match: a person decides
            let mut reviews: HashMap<&str, Vec<(usize, f64)>> = HashMap::new();
            let established = |g: usize, members: &Vec<BTreeSet<&str>>, x: &str| members[g].len() > 1 || members[g].iter().any(|m| is_tbo(m) || *m < x);
            for x in ids.iter().filter(|x| !is_tbo(x)) {
                let g = group[x];
                let mut score: BTreeMap<usize, f64> = BTreeMap::new();
                for (o, p) in near.get(x).into_iter().flatten() {
                    let h = group[o];
                    if reviews.contains_key(o) || (h != g && (members[h].iter().any(|m| ix.recs[*m].sup == ix.recs[*x].sup) || !established(h, &members, x))) { continue; }
                    let b = score.entry(h).or_insert(0.0); *b = b.max(*p);
                }
                let mut open: Vec<(usize, f64)> = score.into_iter().collect();
                open.sort_by(|a, b| b.1.total_cmp(&a.1));
                let mine = open.iter().find(|o| o.0 == g).map(|o| o.1);
                let other = open.iter().find(|o| o.0 != g).map(|o| o.1);
                let unsure = match (mine, other) { (Some(m), Some(o)) => m < 1.5 && m - o < CLOSE, (None, Some(_)) => members[g].len() == 1, _ => false };
                if unsure { members[g].remove(x); open.truncate(3); reviews.insert(x, open); }
            }
            // 3. give each group its hotel: TBO's own, else the merge-made hotel most of it is in, else a new one
            let mut taken: HashSet<String> = HashSet::new();
            let mut hotel: HashMap<usize, Option<String>> = HashMap::new();
            let mut order: Vec<usize> = (0..members.len()).filter(|g| !members[*g].is_empty()).collect();
            order.sort_by_key(|g| std::cmp::Reverse(members[*g].len()));
            for g in &order {
                let own = members[*g].iter().find(|m| is_tbo(m)).map(|m| m.to_string());
                let h = own.or_else(|| {
                    let mut n: BTreeMap<String, usize> = BTreeMap::new();
                    for m in &members[*g] { if let Some(h) = &self.listings[*m].hotel { if self.hotels[h].merged && !taken.contains(h) { *n.entry(h.clone()).or_insert(0) += 1; } } }
                    n.into_iter().rev().max_by_key(|x| x.1).map(|x| x.0)
                });
                if let Some(h) = &h { taken.insert(h.clone()); }
                hotel.insert(*g, h);
            }
            let plan: Vec<(usize, Vec<(String, Option<f64>)>)> = order.iter().map(|g| (*g, members[*g].iter().filter(|m| !is_tbo(m)).map(|m| {
                let p = near.get(m).into_iter().flatten().filter(|(o, _)| group[o] == *g && !reviews.contains_key(o)).map(|x| x.1).fold(None, |a: Option<f64>, b| Some(a.map_or(b, |a| a.max(b))));
                (m.to_string(), p.filter(|p| *p < 1.5)) }).collect())).collect();
            let reviews: Vec<(String, Vec<(usize, f64)>)> = reviews.into_iter().map(|(x, o)| (x.to_string(), o)).collect();
            let founder: HashMap<usize, String> = members.iter().enumerate().filter_map(|(g, m)| m.iter().next().map(|x| (g, x.to_string()))).collect();

            // 4. apply what is different: first everything that leaves a hotel, then everything that joins one
            let mut left: HashSet<String> = HashSet::new();
            for (id, _) in &reviews { left.extend(self.unlink(id)); }
            for (g, ms) in &plan { for (id, _) in ms { if self.listings[id].hotel.is_some() && self.listings[id].hotel != hotel[g] { left.extend(self.unlink(id)); } } }
            for (g, ms) in plan {
                let mut h = hotel[&g].clone();
                for (id, p) in ms {
                    if self.listings[&id].hotel.is_none() {
                        let x = h.get_or_insert_with(|| self.create(&founder[&g])).clone();
                        self.link(&id, &x, p);
                    } else if self.listings[&id].prob != p { self.listings.get_mut(&id).unwrap().prob = p; self.d.listings.insert(id.clone()); }
                    self.d.reviews.insert(id, vec![]);
                }
                hotel.insert(g, h);
            }
            for h in left { self.retire(&h); }
            for (id, open) in reviews {
                let open = open.into_iter().filter_map(|(g, p)| hotel.get(&g).cloned().flatten().map(|h| (h, p))).collect();
                self.d.reviews.insert(id, open);
            }
        }
    }

    /// A place in hotel `h` opened up: listings whose hotel was made for lack of a place, or that are held, may want it.
    fn freed(&mut self, h: &str, model: &Model) {
        self.retire(h);
        if !self.hotels[h].active { return; }
        let city = self.hotels[h].city.clone();
        let Some(ix) = self.index.get(&city) else { return };
        let near: Vec<String> = match ix.recs.get(h).or_else(|| self.hotels[h].members.values().next().and_then(|m| ix.recs.get(m))) {
            Some(r) => ix.candidates(r).into_iter().filter(|o| self.listings.get(o).is_some_and(|l| l.hotel.is_none()
                || (l.prob.is_none() && self.hotels[l.hotel.as_ref().unwrap()].members.len() == 1))).collect(),
            None => vec![],
        };
        for id in near { self.decide(&id, model); }
    }

    /// A merge-made hotel that no supplier lists any more is switched off, not removed.
    fn retire(&mut self, h: &str) {
        let x = self.hotels.get_mut(h).unwrap();
        if x.merged && x.members.is_empty() { x.active = false; }
    }

    fn link(&mut self, id: &str, h: &str, prob: Option<f64>) {
        let l = self.listings.get_mut(id).unwrap();
        l.hotel = Some(h.into()); l.prob = prob;
        let sup = l.sup.clone();
        let x = self.hotels.get_mut(h).unwrap();
        x.members.insert(sup, id.into()); x.active = true;
        for s in [&mut self.d.hotels, &mut self.d.photos] { s.insert(h.into()); }
        self.d.listings.insert(id.into());
        self.map_rooms(id);
    }

    fn unlink(&mut self, id: &str) -> Option<String> {
        let l = self.listings.get_mut(id).unwrap();
        l.prob = None; l.room_map.clear();
        let h = l.hotel.take()?;
        let sup = l.sup.clone();
        self.hotels.get_mut(&h).unwrap().members.remove(&sup);
        for s in [&mut self.d.hotels, &mut self.d.photos] { s.insert(h.clone()); }
        for s in [&mut self.d.listings, &mut self.d.remapped] { s.insert(id.into()); }
        Some(h)
    }

    fn create(&mut self, id: &str) -> String {
        let h = format!("TBO-M{:02}-{:05}", self.partition, self.next_hotel);
        self.next_hotel += 1;
        let l = &self.listings[id];
        self.hotels.insert(h.clone(), Hotel { city: l.city.clone(), merged: true, active: true, data: l.data["hotel"].clone(), shown: l.data["hotel"].clone(), rooms: vec![], members: HashMap::new() });
        h
    }

    // ---------------------------------------------------------------- merging and enriching
    /// Pair the listing's rooms with the hotel's room types, best first, one to one. What is left becomes new room types.
    fn map_rooms(&mut self, id: &str) {
        let l = &self.listings[id];
        self.d.remapped.insert(id.into());
        let Some(h) = l.hotel.clone() else { return };
        let mine: Vec<(String, String, Option<i32>, Option<f64>, Room)> = rooms_of(l).into_iter().map(|(rid, r)| {
            let n = s_of(&r["room_name"]);
            let p = parse_room(&n, &l.sup);
            (rid, n, r["max_occupancy"].as_f64().map(|x| x as i32), r["size_m2"].as_f64(), p) }).collect();
        let sup = l.sup.clone();
        let hotel = self.hotels.get_mut(&h).unwrap();
        let mut edges: Vec<(f64, usize, usize)> = vec![];
        for (i, m) in mine.iter().enumerate() {
            for (j, t) in hotel.rooms.iter().enumerate() {
                if let Some(s) = room_score(&m.4, &t.parsed) {
                    let size = match (m.3, t.size) { (Some(a), Some(b)) if a > 0.0 && b > 0.0 => (0.5 - (a / b).ln().abs() * 2.5).max(0.0), _ => 0.0 };
                    edges.push((s + size, i, j));
                }
            }
        }
        edges.sort_by(|a, b| b.0.total_cmp(&a.0).then((a.1, a.2).cmp(&(b.1, b.2))));
        let (mut map, mut used) = (vec![None; mine.len()], HashSet::new());
        for (_, i, j) in edges { if map[i].is_none() && used.insert(j) { map[i] = Some(hotel.rooms[j].id.clone()); } }
        let mut n = hotel.rooms.iter().filter_map(|r| r.id.rsplit("-R").next()?.parse::<u32>().ok()).max().unwrap_or(0);
        let mut out = HashMap::new();
        for (i, m) in mine.iter().enumerate() {
            let rt = map[i].clone().unwrap_or_else(|| {
                n += 1;
                let rid = format!("{h}-R{n:02}");
                hotel.rooms.push(RoomType { id: rid.clone(), name: room_name(&m.4, &m.1), occ: m.2, size: m.3, source: sup.clone(), parsed: m.4.clone() });
                rid
            });
            out.insert(m.0.clone(), rt);
        }
        self.listings.get_mut(id).unwrap().room_map = out;
        self.d.hotels.insert(h);
    }

    /// Before saving: rebuild what the changed hotels take from their suppliers.
    /// A catalogue hotel only gets its empty fields filled; a merge-made hotel is built from its listings, in supplier order.
    pub fn enrich(&mut self) -> Vec<(String, &'static str, String)> {
        let mut amenities = vec![];
        for h in self.d.hotels.iter() {
            let x = self.hotels.get_mut(h).unwrap();
            let mut members: Vec<(&String, &String)> = x.members.iter().collect();
            members.sort();
            let mut data = if x.merged && !members.is_empty() { json!({}) } else { x.data.clone() };
            let mut seen = HashSet::new();
            for (sup, id) in &members {
                let l = &self.listings[*id];
                for k in ["name", "chain", "address", "locality", "lat", "lon", "phone", "stars"] {
                    if data[k].is_null() && !l.data["hotel"][k].is_null() { data[k] = l.data["hotel"][k].clone(); }
                }
                for a in l.data["amenities"].as_array().into_iter().flatten().filter_map(|a| convert::amenity(a.as_str().unwrap_or(""))) {
                    if seen.insert(a) { amenities.push((h.clone(), a, (*sup).clone())); }
                }
            }
            if x.merged { x.data = data.clone(); }
            x.shown = data;
            let used: HashSet<&String> = x.members.values().flat_map(|id| self.listings[id].room_map.values()).collect();
            let dead: Vec<String> = x.rooms.iter().filter(|r| r.source != "catalogue" && !used.contains(&r.id)).map(|r| r.id.clone()).collect();
            x.rooms.retain(|r| !dead.contains(&r.id));
            self.d.room_types_deleted.extend(dead);
        }
        amenities
    }
}
