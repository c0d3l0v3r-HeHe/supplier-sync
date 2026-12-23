//! Photo enrichment, kept out of the matching path because it downloads files.
//! The same picture arrives from several suppliers in different sizes, crops and qualities: a difference hash finds the copies.
//! TBO's own photos always stay; of new pictures, the largest copy is added.
use image::{imageops::FilterType, DynamicImage};
use postgres::{Client, NoTls};
use std::io::Read;
use std::time::Duration;

use crate::store::{supplier_photos, Res};

const CROPS: [f64; 4] = [1.0, 0.94, 0.88, 0.82];       // centre crops, so a cropped copy still matches its original
const MAX_BITS: u32 = 10;

fn dhash(im: &DynamicImage) -> u64 {
    let g = im.grayscale().resize_exact(9, 8, FilterType::Lanczos3).to_luma8();
    let mut h = 0u64;
    for y in 0..8 { for x in 0..8 { h = (h << 1) | (g.get_pixel(x, y)[0] > g.get_pixel(x + 1, y)[0]) as u64; } }
    h
}

fn hashes(bytes: &[u8]) -> Res<Vec<i64>> {
    let im = image::load_from_memory(bytes)?;
    let (w, h) = (im.width() as f64, im.height() as f64);
    Ok(CROPS.iter().map(|c| dhash(&im.crop_imm((w * (1.0 - c) / 2.0) as u32, (h * (1.0 - c) / 2.0) as u32, (w * c) as u32, (h * c) as u32)) as i64).collect())
}

fn same(a: &[i64], b: &[i64]) -> bool {
    let near = |x: i64, y: i64| (x ^ y).count_ones() <= MAX_BITS;
    b.iter().any(|x| near(a[0], *x)) || a.iter().any(|x| near(*x, b[0]))
}

fn hash_of(db: &mut impl postgres::GenericClient, file: &str, catalogue: &str) -> Res<Vec<i64>> {
    if let Some(r) = db.query_opt("SELECT h FROM photo_hash WHERE file = $1", &[&file])? { return Ok(r.get(0)); }
    let mut buf = vec![];
    if file.starts_with("http") { ureq::get(file).timeout(Duration::from_secs(10)).call()?.into_reader().take(20_000_000).read_to_end(&mut buf)?; }
    else { buf = std::fs::read(format!("{catalogue}/{file}"))?; }
    let h = hashes(&buf)?;
    db.execute("INSERT INTO photo_hash (file, h) VALUES ($1, $2) ON CONFLICT DO NOTHING", &[&file, &h])?;
    Ok(h)
}

fn one(db: &mut Client, catalogue: &str) -> Res<bool> {
    let mut tx = db.transaction()?;
    let Some(r) = tx.query_opt("SELECT tbo_hotel_id, requested_at::text FROM photo_todo WHERE requested_at < now() - interval '1 second' ORDER BY requested_at LIMIT 1 FOR UPDATE SKIP LOCKED", &[])? else { return Ok(false) };
    let hotel: String = r.get(0);
    let own: Vec<String> = tx.query("SELECT file FROM photo WHERE tbo_hotel_id = $1 AND source = 'catalogue'", &[&hotel])?.iter().map(|r| r.get(0)).collect();
    let mut have = vec![];
    for f in own { match hash_of(&mut tx, &f, catalogue) { Ok(h) => have.push(h), Err(e) => eprintln!("photo {f}: {e}") } }
    let mut theirs = supplier_photos(&mut tx, &hotel)?;
    theirs.sort_by_key(|p| std::cmp::Reverse(p.2 as i64 * p.3 as i64));
    tx.execute("DELETE FROM photo WHERE tbo_hotel_id = $1 AND source <> 'catalogue'", &[&hotel])?;
    for (sup, url, w, h) in theirs {
        let x = match hash_of(&mut tx, &url, catalogue) { Ok(x) => x, Err(e) => { eprintln!("photo {url}: {e}"); continue } };
        if have.iter().any(|y| same(&x, y)) { continue; }
        have.push(x);
        tx.execute("INSERT INTO photo (tbo_hotel_id, file, width, height, source) VALUES ($1, $2, $3, $4, $5) ON CONFLICT DO NOTHING", &[&hotel, &url, &w, &h, &sup])?;
    }
    tx.execute("DELETE FROM photo_todo WHERE tbo_hotel_id = $1", &[&hotel])?;
    tx.commit()?;
    Ok(true)
}

pub fn run(url: &str, threads: usize, catalogue: &str) {
    std::thread::scope(|s| for _ in 0..threads { s.spawn(|| loop {
        let Ok(mut db) = Client::connect(url, NoTls) else { std::thread::sleep(Duration::from_secs(2)); continue };
        loop { match one(&mut db, catalogue) {
            Ok(true) => {}
            Ok(false) => std::thread::sleep(Duration::from_millis(500)),
            Err(e) => { eprintln!("enricher: {e}"); std::thread::sleep(Duration::from_secs(1)); break; }
        } }
    }); });
}
