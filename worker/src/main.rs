//! The sync worker. Several run at once in one Kafka consumer group; each partition (its cities) belongs to exactly one of them.
//!   worker match      stream + batch + db topics -> block, score, link or create, merge, enrich -> PostgreSQL
//!   worker photos     compares supplier photos and adds the new ones
//!   worker texts | features <model.json>     offline, for the trainer: see offline.rs
//!   worker bulk-merge CODE=SOURCE ...        offline, the single-script baseline of the merge tests: see bulk.rs
//!
//! Model versions: the active one is the last row of model_activation (none: version 1, the model baked into the image). Each
//! worker checks it between batches and switches there, never in the middle of one. Workers on this computer read version N from
//! the models volume (MODELS_DIR); workers on other computers have no such volume and fetch it from the trainer (MODELS_URL). Partitions are then read again, because the
//! in-memory index holds text vectors made with the old model's vocabularies. New changes use the new model at once; hotels
//! already linked are decided again at the next full merge.
//!
//! Exactly once: hotels and Kafka offsets are saved in one PostgreSQL transaction, guarded by the partition's epoch. A worker that
//! crashes before the commit leaves nothing behind; one that crashes after it finds the offsets and skips what is already applied;
//! one that lost its partition is refused by the epoch and has to read the partition again.
mod bulk;
mod convert;
mod matching;
mod offline;
mod photos;
mod state;
mod store;

use postgres::{Client, NoTls};
use rdkafka::client::ClientContext;
use rdkafka::config::ClientConfig;
use rdkafka::consumer::{BaseConsumer, CommitMode, Consumer, ConsumerContext, Rebalance};
use rdkafka::message::Message;
use rdkafka::{Offset, TopicPartitionList};
use serde_json::Value;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use matching::Model;
use state::Part;

pub const TOPICS: [&str; 3] = ["supplier.stream", "supplier.batch", "supplier.db"];   // in the order a worker takes them: live changes first

fn env(k: &str, d: &str) -> String { std::env::var(k).ok().filter(|v| !v.is_empty()).unwrap_or(d.into()) }

struct Ctx { generation: AtomicU64 }
impl ClientContext for Ctx {}
impl ConsumerContext for Ctx {
    fn pre_rebalance(&self, _: &BaseConsumer<Self>, r: &Rebalance) {
        self.generation.fetch_add(1, Ordering::SeqCst);
        if let Rebalance::Assign(t) = r {
            let mut p: Vec<i32> = t.elements().iter().map(|e| e.partition()).collect();
            p.sort(); p.dedup();
            println!("assigned partitions {p:?}");
        }
    }
}

type Msgs = Vec<(usize, i64, Vec<u8>)>;             // topic, offset, payload

struct Cfg { url: String, partitions: i32, worker: String, builtin: String, models: String, models_url: String }

/// Apply one partition's messages and save. If saving fails, or another worker has loaded the partition meanwhile, the state is read
/// again and the messages are tried again: those the database already has are skipped, so nothing is lost or applied twice.
fn run_partition(cfg: &Cfg, c: &BaseConsumer<Ctx>, db: &mut Option<Client>, slot: Option<Part>, partition: i32, msgs: &Msgs, model: &Model) -> (Part, usize) {
    let mut slot = slot;
    loop {
        let r: store::Res<Option<(Part, usize)>> = (|| {
            if db.as_ref().is_none_or(|d| d.is_closed()) { *db = Some(Client::connect(&cfg.url, NoTls)?); }
            let conn = db.as_mut().unwrap();
            let mut p = match slot.take() {
                Some(p) => p,
                None => {
                    let t = Instant::now();
                    let mut p = store::load(conn, partition, cfg.partitions, &cfg.worker, model)?;
                    for t in 0..3 {                 // the topics were emptied and start again from 0: old offsets mean nothing
                        let (_, hi) = c.fetch_watermarks(TOPICS[t], partition, Duration::from_secs(10))?;
                        if p.offsets[t] > hi { println!("{} [{partition}] is shorter than what was read: starting over", TOPICS[t]); p.offsets[t] = 0; }
                    }
                    println!("partition {partition}: {} hotels, {} listings loaded in {} ms", p.hotels.len(), p.listings.len(), t.elapsed().as_millis());
                    p
                }
            };
            let (mut off, mut n) = (p.offsets, 0);
            for (t, o, payload) in msgs {
                if *o < off[*t] { continue; }                                      // already in the database
                let res = serde_json::from_slice::<Value>(payload).map_err(|_| "not JSON").and_then(|v| p.apply(&v, model));
                if let Err(e) = res { eprintln!("{} [{partition}] {o}: {e}", TOPICS[*t]); p.d.dead.push((*t, *o, String::from_utf8_lossy(payload).replace('\0', ""))); }
                off[*t] = o + 1;
                n += 1;
            }
            if n > 0 && !store::save(conn, &mut p, off, &cfg.worker)? { return Ok(None); }
            Ok(Some((p, n)))
        })();
        match r {
            Ok(Some(x)) => return x,
            Ok(None) => { println!("partition {partition}: loaded by another worker meanwhile; reading it again"); std::thread::sleep(Duration::from_millis(200)); }
            Err(e) => { eprintln!("partition {partition}: {e:?}; trying again"); std::thread::sleep(Duration::from_secs(1)); }
        }
    }
}

/// The model version that should be in use, if the database answers.
fn active_version(db: &mut Option<Client>, url: &str) -> Option<i32> {
    if db.as_ref().is_none_or(|d| d.is_closed()) { *db = Client::connect(url, NoTls).ok(); }
    let r = db.as_mut()?.query_opt("SELECT version FROM model_activation ORDER BY id DESC LIMIT 1", &[]);
    match r {
        Ok(row) => Some(row.map_or(1, |r| r.get(0))),
        Err(_) => { *db = None; None }
    }
}

fn model_file(cfg: &Cfg, version: i32) -> Result<String, String> {
    if version == 1 { return Ok(cfg.builtin.clone()); }
    if cfg.models_url.is_empty() { return Ok(format!("{}/hotel_model_v{version}.json", cfg.models)); }
    // another computer: fetch the file from the trainer into a local copy, then load it like any other
    let url = format!("{}/models/{version}/file", cfg.models_url.trim_end_matches('/'));
    let body = ureq::get(&url).timeout(Duration::from_secs(60)).call().map_err(|e| format!("{url}: {e}"))?.into_string().map_err(|e| e.to_string())?;
    let path = format!("{}/hotel_model_v{version}.json", std::env::temp_dir().display());
    std::fs::write(&path, body).map_err(|e| e.to_string())?;
    Ok(path)
}

fn run_matcher(cfg: Cfg, model: Model, threads: usize) {
    let mut model = model;
    let (mut version, mut refused, mut checked, mut vdb): (i32, Option<i32>, Option<Instant>, Option<Client>) = (1, None, None, None);
    let c: BaseConsumer<Ctx> = ClientConfig::new().set("bootstrap.servers", env("KAFKA", "kafka:9092")).set("group.id", "sync-workers")
        .set("enable.auto.commit", "false").set("auto.offset.reset", "earliest").set("partition.assignment.strategy", "range")
        .set("session.timeout.ms", env("SESSION_TIMEOUT_MS", "10000")).set("queued.max.messages.kbytes", "2048")     // a short local queue, so a dump cannot pile up in front of live changes
        .set("fetch.message.max.bytes", "131072").set("fetch.wait.max.ms", "50").set("topic.metadata.refresh.interval.ms", "10000")
        .create_with_context(Ctx { generation: AtomicU64::new(0) }).expect("kafka consumer");
    c.subscribe(&TOPICS).expect("subscribe");
    let mut parts: HashMap<i32, Part> = HashMap::new();
    let mut dbs: Vec<Option<Client>> = (0..threads).map(|_| None).collect();
    let mut generation = 0;
    println!("{} ready, {threads} threads", cfg.worker);
    loop {
        // between batches: is another model version active now?
        if checked.is_none_or(|t| t.elapsed() > Duration::from_secs(2)) {
            checked = Some(Instant::now());
            if let Some(v) = active_version(&mut vdb, &cfg.url).filter(|v| *v != version && Some(*v) != refused) {
                match model_file(&cfg, v).and_then(|f| matching::try_load_model(&f)).and_then(|m| if m.has_trees() { Ok(m) } else { Err("no trees".into()) }) {
                    Ok(m) => {
                        println!("model: switched from version {version} to version {v}; partitions are read again");
                        (model, version, refused) = (m, v, None);
                        parts.clear();
                    }
                    Err(e) => { eprintln!("model version {v} refused ({e}); staying with version {version}"); refused = Some(v); }
                }
            }
        }
        let (start, mut got): (Instant, HashMap<i32, Msgs>) = (Instant::now(), HashMap::new());
        let mut n = 0;
        while n < 4000 && start.elapsed() < Duration::from_millis(50) {
            match c.poll(Duration::from_millis(20)) {
                Some(Ok(m)) => {
                    let now = c.context().generation.load(Ordering::SeqCst);
                    if now != generation { got.clear(); n = 0; parts.clear(); generation = now; }     // partitions changed hands: start from what is saved
                    let t = TOPICS.iter().position(|t| *t == m.topic()).unwrap();
                    got.entry(m.partition()).or_default().push((t, m.offset(), m.payload().unwrap_or(b"").to_vec()));
                    n += 1;
                }
                Some(Err(e)) => eprintln!("kafka: {e}"),
                None => if n > 0 { break },
            }
        }
        let now = c.context().generation.load(Ordering::SeqCst);
        if now != generation { parts.clear(); generation = now; continue; }
        if got.is_empty() { continue; }
        let mut work: Vec<(i32, Msgs, Option<Part>)> = got.into_iter().map(|(p, mut m)| { m.sort_by_key(|x| (x.0, x.1)); let s = parts.remove(&p); (p, m, s) }).collect();
        work.sort_by_key(|w| w.1.len());                                                        // pop() takes the biggest first
        let queue = std::sync::Mutex::new(work);
        let done = std::sync::Mutex::new(vec![]);
        std::thread::scope(|s| for db in dbs.iter_mut() { s.spawn(|| while let Some((p, m, slot)) = { let x = queue.lock().unwrap().pop(); x } {
            let (part, k) = run_partition(&cfg, &c, db, slot, p, &m, &model);
            done.lock().unwrap().push((p, part, k));
        }); });
        // Kafka's own offsets are only for restarts and lag figures; the ones in PostgreSQL decide what is applied
        let (mut tpl, mut applied) = (TopicPartitionList::new(), 0);
        for (p, part, k) in done.into_inner().unwrap() {
            for t in 0..3 { if part.offsets[t] > 0 { tpl.add_partition_offset(TOPICS[t], p, Offset::Offset(part.offsets[t])).ok(); } }
            applied += k;
            parts.insert(p, part);
        }
        if tpl.count() > 0 { if let Err(e) = c.commit(&tpl, CommitMode::Async) { eprintln!("commit: {e}"); } }
        if applied >= 500 { println!("applied {applied} messages in {} ms", start.elapsed().as_millis()); }
    }
}

fn main() {
    // a bug must stop the worker, visibly, rather than leave a partition silently stuck: another worker takes over
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |i| { hook(i); std::process::exit(1); }));
    let url = env("DATABASE_URL", "");
    let threads: usize = env("THREADS", "4").parse().unwrap();
    match std::env::args().nth(1).as_deref() {
        Some("match") => {
            let builtin = env("MODEL", "/app/hotel_model.json");
            let model = matching::load_model(&builtin);
            run_matcher(Cfg { url, partitions: env("PARTITIONS", "16").parse().unwrap(), worker: env("HOSTNAME", "worker"), builtin,
                              models: env("MODELS_DIR", "/models"), models_url: env("MODELS_URL", "") }, model, threads)
        }
        Some("texts") => offline::texts(),
        Some("features") => offline::features(&std::env::args().nth(2).expect("worker features <model.json>")),
        Some("bulk-merge") => bulk::run(&std::env::args().skip(2).collect::<Vec<_>>()),
        Some("photos") => photos::run(&url, threads, &env("CATALOGUE_IMAGES", "/catalogue/images")),
        _ => panic!("mode: match | photos | texts | features <model.json> | bulk-merge CODE=SOURCE ..."),
    }
}
