//! PostgreSQL: load a partition's cities, and save a batch of changes with its Kafka offsets in one transaction.
use postgres::Client;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

use crate::convert::parse_room;
use crate::matching::{f_of, s_of, Model};
use crate::state::{rec_of, Dirty, Hotel, Listing, Part, RoomType, TBO};

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub fn load(db: &mut Client, partition: i32, partitions: i32, worker: &str, model: &Model) -> Res<Part> {
    let mut tx = db.transaction()?;
    // taking the partition raises its epoch: whoever had it before can no longer save
    let row = tx.query_one("INSERT INTO partition_state (partition, epoch, worker) VALUES ($1, 1, $2) ON CONFLICT (partition) DO UPDATE
        SET epoch = partition_state.epoch + 1, worker = $2, updated_at = now() RETURNING epoch, offsets", &[&partition, &worker])?;
    let off: Vec<i64> = row.get(1);
    let mut p = Part { partition, epoch: row.get(0), offsets: [off[0], off[1], off[2]], index: HashMap::new(), listings: HashMap::new(), hotels: HashMap::new(),
                       room_of: HashMap::new(), rejected: HashSet::new(), next_hotel: 1, d: Dirty::default() };
    let cities: Vec<String> = tx.query("SELECT name FROM city WHERE city_id % $1 = $2", &[&partitions, &partition])?.iter().map(|r| r.get(0)).collect();
    let prefix = format!("TBO-M{partition:02}-");
    for r in tx.query("SELECT tbo_hotel_id, city, source, active, coalesce(own, jsonb_build_object('name', name, 'chain', chain, 'address', address, 'locality', locality,
            'lat', lat, 'lon', lon, 'phone', phone, 'stars', stars)) FROM hotel WHERE city = ANY($1)", &[&cities])? {
        let (id, city, source, active, data): (String, String, String, bool, Value) = (r.get(0), r.get(1), r.get(2), r.get(3), r.get(4));
        if let Some(n) = id.strip_prefix(&prefix).and_then(|x| x.parse::<u32>().ok()) { p.next_hotel = p.next_hotel.max(n + 1); }
        let merged = source != "catalogue";
        if !merged && active { p.index.entry(city.clone()).or_default().add(rec_of(&id, TBO, &city, &data, model)); }
        p.hotels.insert(id, Hotel { city, merged, active, shown: data.clone(), data, rooms: vec![], members: HashMap::new() });
    }
    for r in tx.query("SELECT t.tbo_hotel_id, t.tbo_room_id, t.room_name, t.max_occupancy, t.size_m2::float8, t.source FROM room_type t JOIN hotel h USING (tbo_hotel_id)
            WHERE h.city = ANY($1) ORDER BY 2", &[&cities])? {
        let (h, name, source): (String, String, String) = (r.get(0), r.get(2), r.get(5));
        let parsed = parse_room(&name, if source == "catalogue" { TBO } else { &source });
        p.hotels.get_mut(&h).unwrap().rooms.push(RoomType { id: r.get(1), name, occ: r.get(3), size: r.get(4), source, parsed });
    }
    for r in tx.query("SELECT listing_id, supplier, version, deleted, data, city, position, last_job, tbo_hotel_id, match_prob::float8 FROM supplier_listing WHERE city = ANY($1)", &[&cities])? {
        let id: String = r.get(0);
        let l = Listing { sup: r.get(1), version: r.get(2), deleted: r.get(3), data: r.get(4), city: r.get(5), pos: r.get(6), job: r.get(7), hotel: r.get(8), prob: r.get(9), room_map: HashMap::new() };
        if !l.deleted {
            p.index.entry(l.city.clone()).or_default().add(rec_of(&id, &l.sup, &l.city, &l.data["hotel"], model));
            if let Some(h) = &l.hotel { p.hotels.get_mut(h).ok_or(format!("{id} is linked to {h}, which is in another city"))?.members.insert(l.sup.clone(), id.clone()); }
        }
        for x in l.data["rooms"].as_array().into_iter().flatten() { p.room_of.insert(s_of(&x["room_listing_id"]), id.clone()); }
        p.listings.insert(id, l);
    }
    for r in tx.query("SELECT r.listing_id, r.room_listing_id, r.tbo_room_id FROM supplier_room r JOIN supplier_listing l USING (listing_id)
            WHERE l.city = ANY($1) AND r.tbo_room_id IS NOT NULL", &[&cities])? {
        p.listings.get_mut(r.get::<_, &str>(0)).unwrap().room_map.insert(r.get(1), r.get(2));
    }
    for r in tx.query("SELECT listing_id, tbo_hotel_id FROM review_queue WHERE decision = 'different'", &[])? { p.rejected.insert((r.get(0), r.get(1))); }
    tx.commit()?;
    Ok(p)
}

/// Ok(false): another worker has taken the partition since; nothing was written.
pub fn save(db: &mut Client, p: &mut Part, offsets: [i64; 3], worker: &str) -> Res<bool> {
    let amenities = p.enrich();
    let mut tx = db.transaction()?;
    let ok = tx.execute("UPDATE partition_state SET offsets = $3, epoch = epoch, worker = $4, updated_at = now() WHERE partition = $1 AND epoch = $2",
                        &[&p.partition, &p.epoch, &offsets.to_vec(), &worker])?;
    if ok == 0 { return Ok(false); }
    let d = &p.d;

    if !d.hotels.is_empty() {
        let hs: Vec<&String> = d.hotels.iter().collect();
        let (mut id, mut city, mut src, mut act, mut data) = (vec![], vec![], vec![], vec![], vec![]);
        for h in &hs {
            let x = &p.hotels[*h];
            id.push(*h); city.push(&x.city); src.push(if x.merged { "merge" } else { "catalogue" }); act.push(x.active); data.push(x.shown.to_string());
        }
        tx.execute("INSERT INTO hotel (tbo_hotel_id, city, source, active, name, chain, address, locality, lat, lon, phone, stars)
            SELECT i, c, s, a, d->>'name', d->>'chain', d->>'address', d->>'locality', (d->>'lat')::float8, (d->>'lon')::float8, d->>'phone', (d->>'stars')::real
            FROM (SELECT i, c, s, a, d::jsonb d FROM unnest($1::text[], $2::text[], $3::text[], $4::bool[], $5::text[]) u(i, c, s, a, d)) u
            ON CONFLICT (tbo_hotel_id) DO UPDATE SET active = EXCLUDED.active, name = EXCLUDED.name, chain = EXCLUDED.chain, address = EXCLUDED.address,
              locality = EXCLUDED.locality, lat = EXCLUDED.lat, lon = EXCLUDED.lon, phone = EXCLUDED.phone, stars = EXCLUDED.stars, updated_at = now()
            WHERE (hotel.active, hotel.name, hotel.chain, hotel.address, hotel.locality, hotel.lat, hotel.lon, hotel.phone, hotel.stars) IS DISTINCT FROM
              (EXCLUDED.active, EXCLUDED.name, EXCLUDED.chain, EXCLUDED.address, EXCLUDED.locality, EXCLUDED.lat, EXCLUDED.lon, EXCLUDED.phone, EXCLUDED.stars)",
            &[&id, &city, &src, &act, &data])?;
    }
    if !d.gone.is_empty() {                                    // moved to another worker's city: only remove the row if that worker has not taken it yet
        let (gone, cities): (Vec<&String>, Vec<&String>) = (d.gone.iter().collect(), p.index.keys().collect());
        tx.execute("DELETE FROM review_queue WHERE listing_id = ANY($1)", &[&gone])?;
        tx.execute("DELETE FROM supplier_listing WHERE listing_id = ANY($1) AND city = ANY($2)", &[&gone, &cities])?;
    }
    if !d.listings.is_empty() {
        let (mut id, mut sup, mut ver, mut del, mut data, mut city, mut pos, mut job, mut hotel, mut prob) = (vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![]);
        for i in &d.listings {
            let l = &p.listings[i];
            id.push(i); sup.push(&l.sup); ver.push(l.version); del.push(l.deleted); data.push(l.data.to_string()); city.push(&l.city);
            pos.push(l.pos); job.push(l.job); hotel.push(l.hotel.as_ref()); prob.push(l.prob);
        }
        tx.execute("INSERT INTO supplier_listing (listing_id, supplier, version, deleted, data, city, position, last_job, tbo_hotel_id, match_prob, matched_at)
            SELECT i, s, v, d, j::jsonb, c, p, o, h, m, CASE WHEN h IS NOT NULL THEN now() END
            FROM unnest($1::text[], $2::text[], $3::int[], $4::bool[], $5::text[], $6::text[], $7::bigint[], $8::bigint[], $9::text[], $10::float8[]) u(i, s, v, d, j, c, p, o, h, m)
            ON CONFLICT (listing_id) DO UPDATE SET version = EXCLUDED.version, deleted = EXCLUDED.deleted, data = EXCLUDED.data, city = EXCLUDED.city,
              position = EXCLUDED.position, last_job = EXCLUDED.last_job, tbo_hotel_id = EXCLUDED.tbo_hotel_id, match_prob = EXCLUDED.match_prob, received_at = now(),
              matched_at = CASE WHEN supplier_listing.tbo_hotel_id IS DISTINCT FROM EXCLUDED.tbo_hotel_id THEN EXCLUDED.matched_at ELSE supplier_listing.matched_at END",
            &[&id, &sup, &ver, &del, &data, &city, &pos, &job, &hotel, &prob])?;
    }
    // rooms: drop the old links first, then unused room types, then add the new ones
    if !d.remapped.is_empty() { tx.execute("DELETE FROM supplier_room WHERE listing_id = ANY($1)", &[&d.remapped.iter().collect::<Vec<_>>()])?; }
    if !d.room_types_deleted.is_empty() { tx.execute("DELETE FROM room_type WHERE tbo_room_id = ANY($1)", &[&d.room_types_deleted])?; }
    let (mut id, mut hotel, mut name, mut occ, mut size, mut src) = (vec![], vec![], vec![], vec![], vec![], vec![]);
    for h in &d.hotels { for r in p.hotels[h].rooms.iter().filter(|r| r.source != "catalogue") {
        id.push(&r.id); hotel.push(h); name.push(&r.name); occ.push(r.occ); size.push(r.size); src.push(&r.source);
    } }
    if !id.is_empty() {
        tx.execute("INSERT INTO room_type (tbo_room_id, tbo_hotel_id, room_name, max_occupancy, size_m2, source)
            SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::float8[], $6::text[]) ON CONFLICT DO NOTHING", &[&id, &hotel, &name, &occ, &size, &src])?;
    }
    let (mut rid, mut lid, mut sup, mut name, mut rt) = (vec![], vec![], vec![], vec![], vec![]);
    for i in &d.remapped {
        let l = &p.listings[i];
        if l.deleted { continue; }
        for r in l.data["rooms"].as_array().into_iter().flatten() {
            let x = s_of(&r["room_listing_id"]);
            rt.push(l.room_map.get(&x)); rid.push(x); lid.push(i); sup.push(&l.sup); name.push(s_of(&r["room_name"]));
        }
    }
    if !rid.is_empty() {
        tx.execute("INSERT INTO supplier_room (room_listing_id, listing_id, supplier, room_name, tbo_room_id) SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[])
            ON CONFLICT (room_listing_id) DO UPDATE SET listing_id = EXCLUDED.listing_id, room_name = EXCLUDED.room_name, tbo_room_id = EXCLUDED.tbo_room_id", &[&rid, &lid, &sup, &name, &rt])?;
    }
    if !d.hotels.is_empty() {
        tx.execute("DELETE FROM amenity WHERE tbo_hotel_id = ANY($1) AND source <> 'catalogue'", &[&d.hotels.iter().collect::<Vec<_>>()])?;
        let (h, a, s): (Vec<&String>, Vec<&str>, Vec<&String>) = (amenities.iter().map(|x| &x.0).collect(), amenities.iter().map(|x| x.1).collect(), amenities.iter().map(|x| &x.2).collect());
        tx.execute("INSERT INTO amenity (tbo_hotel_id, amenity, source) SELECT * FROM unnest($1::text[], $2::text[], $3::text[]) ON CONFLICT DO NOTHING", &[&h, &a, &s])?;
    }
    if !d.photos.is_empty() {
        tx.execute("INSERT INTO photo_todo (tbo_hotel_id) SELECT unnest($1::text[]) ON CONFLICT (tbo_hotel_id) DO UPDATE SET requested_at = clock_timestamp()", &[&d.photos.iter().collect::<Vec<_>>()])?;
    }
    if !d.reviews.is_empty() {
        tx.execute("DELETE FROM review_queue WHERE decision IS NULL AND listing_id = ANY($1)", &[&d.reviews.keys().collect::<Vec<_>>()])?;
        let (mut l, mut h, mut q) = (vec![], vec![], vec![]);
        for (i, hs) in &d.reviews { for (x, pr) in hs { l.push(i); h.push(x); q.push(*pr); } }
        tx.execute("INSERT INTO review_queue (listing_id, tbo_hotel_id, prob) SELECT * FROM unnest($1::text[], $2::text[], $3::float8[]) ON CONFLICT DO NOTHING", &[&l, &h, &q])?;
    }
    if !d.offer_rooms_deleted.is_empty() { tx.execute("DELETE FROM offer WHERE room_listing_id = ANY($1)", &[&d.offer_rooms_deleted.iter().collect::<Vec<_>>()])?; }
    if !d.offers.is_empty() {
        let o: Vec<_> = d.offers.values().collect();
        tx.execute("INSERT INTO offer (offer_id, room_listing_id, supplier, version, raw, total_inr, board, free_cancel_h, pay_at_hotel, available, rooms_left)
            SELECT i, r, s, v, w::jsonb, t::numeric(12, 2), b, f, h, a, l FROM unnest($1::text[], $2::text[], $3::text[], $4::int[], $5::text[], $6::float8[], $7::text[], $8::int[], $9::bool[], $10::bool[], $11::int[])
              u(i, r, s, v, w, t, b, f, h, a, l)
            ON CONFLICT (offer_id) DO UPDATE SET room_listing_id = EXCLUDED.room_listing_id, version = EXCLUDED.version, raw = EXCLUDED.raw, total_inr = EXCLUDED.total_inr, board = EXCLUDED.board,
              free_cancel_h = EXCLUDED.free_cancel_h, pay_at_hotel = EXCLUDED.pay_at_hotel, available = EXCLUDED.available, rooms_left = EXCLUDED.rooms_left, updated_at = now()
            WHERE offer.version < EXCLUDED.version OR (offer.version = EXCLUDED.version AND offer.raw <> EXCLUDED.raw)",
            &[&o.iter().map(|x| &x.id).collect::<Vec<_>>(), &o.iter().map(|x| &x.room).collect::<Vec<_>>(), &o.iter().map(|x| &x.sup).collect::<Vec<_>>(),
              &o.iter().map(|x| x.version).collect::<Vec<_>>(), &o.iter().map(|x| &x.raw).collect::<Vec<_>>(), &o.iter().map(|x| x.total_inr).collect::<Vec<_>>(),
              &o.iter().map(|x| x.board.as_ref()).collect::<Vec<_>>(), &o.iter().map(|x| x.free_cancel_h).collect::<Vec<_>>(), &o.iter().map(|x| x.pay_at_hotel).collect::<Vec<_>>(),
              &o.iter().map(|x| x.available).collect::<Vec<_>>(), &o.iter().map(|x| x.rooms_left).collect::<Vec<_>>()])?;
    }
    for j in &d.jobs { tx.execute("INSERT INTO sync_job_part (job_id, partition) SELECT id, $2 FROM sync_job WHERE id = $1 ON CONFLICT DO NOTHING", &[j, &p.partition])?; }
    for (t, off, payload) in &d.dead {
        tx.execute("INSERT INTO dead_event (topic, partition, kafka_offset, payload) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", &[&crate::TOPICS[*t], &p.partition, off, payload])?;
    }
    tx.commit()?;
    p.offsets = offsets;
    p.d = Dirty::default();
    Ok(true)
}

/// What the photo enricher needs for one hotel.
pub fn supplier_photos(db: &mut impl postgres::GenericClient, hotel: &str) -> Res<Vec<(String, String, i32, i32)>> {
    let mut out = vec![];
    for r in db.query("SELECT l.supplier, s.base_url, l.data -> 'photos' FROM supplier_listing l JOIN supplier s ON s.code = l.supplier WHERE l.tbo_hotel_id = $1 AND NOT l.deleted ORDER BY 1", &[&hotel])? {
        let (sup, base, photos): (String, Option<String>, Option<Value>) = (r.get(0), r.get(1), r.get(2));
        for p in photos.unwrap_or(json!([])).as_array().into_iter().flatten() {
            let u = s_of(&p["url"]);
            let url = if u.starts_with("http") { u } else { format!("{}{}", base.clone().unwrap_or_default().trim_end_matches('/'), u) };
            out.push((sup.clone(), url, f_of(&p["width"]) as i32, f_of(&p["height"]) as i32));
        }
    }
    Ok(out)
}
