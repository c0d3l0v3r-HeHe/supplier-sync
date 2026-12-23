//! worker bulk-merge: the single-script baseline for the whole-database merge tests (tests/whole_db_merge/Baseline/).
//!
//!   DATABASE_URL=... worker bulk-merge [--threads N|all] [--model hotel_model.json] CODE=SOURCE ...
//!
//! One process, no Kafka and no ingestor: it reads each supplier's whole dump (SOURCE: its /db URL, or a file with the same lines),
//! finds every record's TBO city the way the ingestor does, and applies the rows partition by partition with the workers' own code
//! (state.rs: normalise, block, score with the model, link or create, settle at the dump's end, map rooms, enrich; store.rs: load
//! and save), partitions in parallel on N threads. Each partition is saved in one transaction at the end. The pipeline's
//! bookkeeping that only the live system needs (feed positions, held events, Kafka offsets) is left out; cities, listing routes and
//! the merge jobs are written, so the result reads like a pipeline merge. Suppliers with a schema mapping are refused: the
//! baseline only reads TBO's own message format. Prints one JSON line with its timings.
use postgres::{Client, NoTls};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, BufReader, Read};
use std::sync::Mutex;
use std::time::Instant;

use crate::matching::{self, f_of, s_of, Model};
use crate::store;

const PARTITIONS: i32 = 16;

/// The ingestor's simple(): lower case, anything but a-z and 0-9 becomes one space.
fn simple(s: &str) -> String {
    let mut out = String::new();
    for c in s.to_lowercase().chars() {
        if c.is_ascii_lowercase() || c.is_ascii_digit() { out.push(c); } else if !out.ends_with(' ') { out.push(' '); }
    }
    out.trim().to_string()
}

struct Cities { city: HashMap<String, (i32, Option<f64>, Option<f64>)>, alias: HashMap<String, String>, new: Vec<(i32, String, Option<f64>, Option<f64>)> }

impl Cities {
    fn load(db: &mut Client) -> Cities {
        let mut c = Cities { city: HashMap::new(), alias: HashMap::new(), new: vec![] };
        for r in db.query("SELECT city_id, name, aliases, lat, lon FROM city", &[]).expect("cities") {
            let (id, name, aliases): (i32, String, Vec<String>) = (r.get(0), r.get(1), r.get(2));
            c.city.insert(name.clone(), (id, r.get(3), r.get(4)));
            for a in std::iter::once(&name).chain(aliases.iter()) { c.alias.insert(simple(a), name.clone()); }
        }
        c
    }

    /// Ingestor's city_of: by name or other spelling, else the nearest city centre within 40 km, else a new city.
    fn of(&mut self, hotel: &Value) -> Option<String> {
        let text = s_of(&hotel["city"]);
        if let Some(n) = self.alias.get(&simple(&text)) { return Some(n.clone()); }
        let (lat, lon) = (hotel["lat"].as_f64(), hotel["lon"].as_f64());
        if let (Some(lat), Some(lon)) = (lat, lon) {
            let best = self.city.iter().filter_map(|(n, (_, a, b))| {
                let (a, b) = ((*a)?, (*b)?);
                Some((((lat - a) * 111.0).hypot((lon - b) * 111.0 * a.to_radians().cos()), n))
            }).min_by(|x, y| x.0.total_cmp(&y.0).then(x.1.cmp(y.1)));
            if let Some((d, n)) = best { if d <= 40.0 { return Some(n.clone()); } }
        }
        if simple(&text).is_empty() { return None; }
        let (name, id) = (text.trim().to_string(), self.city.values().map(|c| c.0).max().unwrap_or(-1) + 1);
        self.city.insert(name.clone(), (id, lat, lon));
        self.alias.insert(simple(&name), name.clone());
        self.new.push((id, name.clone(), lat, lon));
        Some(name)
    }

    fn partition(&self, name: &str) -> i32 { self.city[name].0 % PARTITIONS }
}

fn read_dump(source: &str) -> (Value, Vec<Value>) {
    let reader: Box<dyn Read> = if source.starts_with("http://") || source.starts_with("https://") {
        Box::new(ureq::get(source).timeout(std::time::Duration::from_secs(600)).call().unwrap_or_else(|e| panic!("{source}: {e}")).into_reader())
    } else {
        Box::new(std::fs::File::open(source).unwrap_or_else(|e| panic!("{source}: {e}")))
    };
    let mut lines = BufReader::with_capacity(1 << 22, reader).lines().map_while(Result::ok).filter(|l| !l.trim().is_empty());
    let head: Value = serde_json::from_str(&lines.next().expect("empty dump")).expect("header");
    assert_eq!(head["type"], "header", "{source}: the dump does not start with a header");
    let (mut rows, mut end) = (vec![], None);
    for l in lines {
        let e: Value = serde_json::from_str(&l).expect("one JSON object per line");
        if e["type"] == "end" { end = Some(e); break; }
        rows.push(e);
    }
    assert!(end.is_some(), "{source}: the dump was cut off (no end line)");
    let ups = rows.iter().filter(|e| e["kind"] == "upsert").count() as i64;
    let rates = rows.iter().filter(|e| e["kind"] == "rate").count() as i64;
    assert_eq!((Some(ups), Some(rates)), (head["hotels"].as_i64(), head["offers"].as_i64()), "{source}: the dump is incomplete");
    (head, rows)
}

pub fn run(args: &[String]) {
    let t0 = Instant::now();
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL");
    let (mut threads, mut model_path, mut sources) = (std::thread::available_parallelism().map_or(4, |n| n.get()), "/app/hotel_model.json".to_string(), vec![]);
    let mut it = args.iter();
    while let Some(a) = it.next() {
        match a.as_str() {
            "--threads" => { let v = it.next().expect("--threads N|all"); if v != "all" { threads = v.parse().expect("--threads N|all"); } }
            "--model" => model_path = it.next().expect("--model path").clone(),
            x => { let (c, s) = x.split_once('=').expect("CODE=SOURCE"); sources.push((c.to_string(), s.to_string())); }
        }
    }
    assert!(!sources.is_empty(), "worker bulk-merge [--threads N|all] [--model path] CODE=SOURCE ...");
    let model: Model = matching::load_model(&model_path);
    let mut db = Client::connect(&url, NoTls).expect("database");
    for (code, _) in &sources {
        let m: Option<Value> = db.query_one("SELECT mapping FROM supplier WHERE code = $1", &[code]).unwrap_or_else(|_| panic!("supplier {code} is not registered")).get(0);
        if m.as_ref().and_then(|m| m["links"].as_array()).is_some_and(|l| !l.is_empty()) { panic!("supplier {code} has a schema mapping: the baseline does not apply mappings"); }
    }

    // 1. read every dump
    let dumps: Vec<(String, Value, Vec<Value>)> = sources.iter().map(|(c, s)| { let (h, r) = read_dump(s); (c.clone(), h, r) }).collect();
    let read_s = t0.elapsed().as_secs_f64();

    // 2. one job per supplier, and every row to its city's partition, in dump order (the ingestor's routing)
    let t1 = Instant::now();
    let mut cities = Cities::load(&mut db);
    let mut route: HashMap<String, (String, String, i32, i64, Vec<String>)> = HashMap::new();     // listing -> supplier, city, version, position, rooms
    let mut room: HashMap<String, String> = HashMap::new();
    let mut work: Vec<Vec<Value>> = (0..PARTITIONS).map(|_| vec![]).collect();
    let (mut held, mut jobs) = (0usize, vec![]);
    for (code, head, rows) in &dumps {
        let pos = head["position"].as_i64().unwrap_or(0);
        let job: i64 = db.query_one("INSERT INTO sync_job (supplier, state, position, hotels, offers, published_at) VALUES ($1, 'merging', $2, $3, $4, now()) RETURNING id",
                                    &[code, &pos, &(head["hotels"].as_i64().unwrap_or(0) as i32), &(head["offers"].as_i64().unwrap_or(0) as i32)]).expect("job").get(0);
        jobs.push(job);
        let mut later = vec![];
        for e in rows {
            match e["kind"].as_str() {
                Some("upsert") => {
                    let lid = s_of(&e["listing_id"]);
                    let known = route.get(&lid).cloned();
                    let ver = e["version"].as_i64().unwrap_or(0) as i32;
                    let city = match &known { Some(k) if k.2 >= ver => Some(k.1.clone()), _ => cities.of(&e["hotel"]) };
                    let Some(city) = city else { held += 1; continue };
                    if known.as_ref().is_none_or(|k| k.2 < ver) {
                        if let Some(k) = known.as_ref().filter(|k| k.1 != city) {
                            work[cities.partition(&k.1) as usize].push(json!({"city": k.1, "pos": pos, "job": null, "e": {"kind": "move_out", "listing_id": lid, "version": ver}}));
                        }
                        let rooms: Vec<String> = e["rooms"].as_array().into_iter().flatten().map(|r| s_of(&r["room_listing_id"])).collect();
                        for r in &rooms { room.insert(r.clone(), lid.clone()); }
                        route.insert(lid.clone(), (code.clone(), city.clone(), ver, pos, rooms));
                    }
                    work[cities.partition(&city) as usize].push(json!({"city": city, "pos": pos, "job": job, "e": e}));
                }
                Some("rate") | Some("delete") => later.push(e),
                _ => held += 1,
            }
        }
        for e in later {                     // prices and removals carry no city: the one of their hotel
            let w = if e["kind"] == "delete" { s_of(&e["listing_id"]) } else { room.get(&s_of(&e["room_listing_id"])).cloned().unwrap_or_default() };
            let Some(city) = route.get(&w).map(|r| r.1.clone()) else { held += 1; continue };
            work[cities.partition(&city) as usize].push(json!({"city": city, "pos": pos, "job": null, "e": e}));
        }
        for p in work.iter_mut() { p.push(json!({"city": "", "pos": pos, "job": job, "e": {"kind": "dump_end", "supplier": code}})); }
    }
    {
        let mut tx = db.transaction().expect("transaction");
        for (id, name, lat, lon) in &cities.new { tx.execute("INSERT INTO city (city_id, name, lat, lon) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", &[id, name, lat, lon]).expect("city"); }
        let (mut id, mut sup, mut city, mut ver, mut pos, mut rooms) = (vec![], vec![], vec![], vec![], vec![], vec![]);
        for (k, r) in &route { id.push(k); sup.push(&r.0); city.push(&r.1); ver.push(r.2); pos.push(r.3); rooms.push(serde_json::to_string(&r.4).unwrap()); }
        tx.execute("INSERT INTO listing_route SELECT i, s, c, v, p, false, ARRAY(SELECT jsonb_array_elements_text(r::jsonb)) FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::bigint[], $6::text[]) u(i, s, c, v, p, r)
            ON CONFLICT (listing_id) DO UPDATE SET city = EXCLUDED.city, version = EXCLUDED.version, position = EXCLUDED.position, rooms = EXCLUDED.rooms",
            &[&id, &sup, &city, &ver, &pos, &rooms]).expect("routes");
        tx.commit().expect("commit");
    }
    let route_s = t1.elapsed().as_secs_f64();

    // 3. the partitions, biggest first, on `threads` threads, each with its own connection
    let t2 = Instant::now();
    let mut queue: Vec<(i32, Vec<Value>)> = work.into_iter().enumerate().map(|(p, m)| (p as i32, m)).collect();
    queue.sort_by_key(|q| q.1.len());
    let total: usize = queue.iter().map(|q| q.1.len()).sum();
    let queue = Mutex::new(queue);
    let done: Mutex<Vec<Value>> = Mutex::new(vec![]);
    let errors = std::sync::atomic::AtomicUsize::new(0);
    std::thread::scope(|s| for _ in 0..threads.max(1) { s.spawn(|| {
        let mut conn = Client::connect(&url, NoTls).expect("database");
        while let Some((p, msgs)) = { let x = queue.lock().unwrap().pop(); x } {
            let t = Instant::now();
            let mut part = store::load(&mut conn, p, PARTITIONS, "bulk-merge", &model).expect("load");
            let loaded = t.elapsed().as_secs_f64();
            for m in &msgs { if part.apply(m, &model).is_err() { errors.fetch_add(1, std::sync::atomic::Ordering::Relaxed); } }
            let applied = t.elapsed().as_secs_f64();
            let off = part.offsets;
            assert!(store::save(&mut conn, &mut part, off, "bulk-merge").expect("save"), "partition {p} was taken by a worker meanwhile");
            done.lock().unwrap().push(json!({"partition": p, "messages": msgs.len(), "load_s": loaded, "apply_s": applied - loaded, "save_s": t.elapsed().as_secs_f64() - applied}));
        }
    }); });
    let merge_s = t2.elapsed().as_secs_f64();
    for j in &jobs { db.execute("UPDATE sync_job SET state = 'done', finished_at = now() WHERE id = $1", &[j]).expect("job done"); }
    let mut parts = done.into_inner().unwrap();
    parts.sort_by_key(|x| x["partition"].as_i64());
    let busiest = parts.iter().map(|x| f_of(&x["load_s"]) + f_of(&x["apply_s"]) + f_of(&x["save_s"])).fold(0.0, f64::max);
    println!("{}", json!({"threads": threads, "suppliers": sources.iter().map(|s| &s.0).collect::<Vec<_>>(), "messages": total, "held": held,
        "errors": errors.into_inner(), "new_cities": cities.new.len(), "read_s": read_s, "route_s": route_s, "merge_s": merge_s,
        "busiest_partition_s": busiest, "seconds": t0.elapsed().as_secs_f64(), "partitions": parts}));
}
