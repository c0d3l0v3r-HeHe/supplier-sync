//! PostgreSQL (schema sightseeing): load a partition's cities, and save a batch of changes with its Kafka offsets in one transaction.
//! The same design as worker/src/store.rs: taking a partition raises its epoch, and a save only goes through with that epoch.
use postgres::Client;
use serde_json::Value;
use std::collections::HashMap;

use crate::state::{Listing, Part, Product, Review, Row};
use crate::tour::Places;

pub type Res<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

pub fn places(tx: &mut impl postgres::GenericClient) -> Res<Places> {
    let mut p = Places::default();
    for r in tx.query("SELECT attraction_id, name, coalesce(other_name, ''), city FROM attraction ORDER BY attraction_id", &[])? {
        p.add(r.get(0), r.get(1), r.get(2), r.get(3));
    }
    Ok(p)
}

pub fn load(db: &mut Client, partition: i32, partitions: i32, worker: &str) -> Res<Part> {
    let mut tx = db.transaction()?;
    // taking the partition raises its epoch: whoever had it before can no longer save
    let row = tx.query_one("INSERT INTO partition_state (partition, epoch, worker) VALUES ($1, 1, $2) ON CONFLICT (partition) DO UPDATE
        SET epoch = partition_state.epoch + 1, worker = $2, updated_at = now() RETURNING epoch, offsets", &[&partition, &worker])?;
    let off: Vec<i64> = row.get(1);
    let mut p = Part::new(partition, places(&mut tx)?);
    p.epoch = row.get(0);
    p.offsets = [off[0], off[1], off[2]];
    let cities: Vec<String> = tx.query("SELECT name FROM city WHERE city_id % $1 = $2", &[&partitions, &partition])?.iter().map(|r| r.get(0)).collect();
    let prefix = format!("TOUR-{partition:02}-");
    for r in tx.query("SELECT product_id, city, active, name, attraction_ids, inclusions, private, access, minutes FROM product WHERE city = ANY($1)", &[&cities])? {
        let id: String = r.get(0);
        if let Some(n) = id.strip_prefix(&prefix).and_then(|x| x.parse::<u32>().ok()) { p.next_product = p.next_product.max(n + 1); }
        p.products.insert(id, Product { city: r.get(1), active: r.get(2), members: HashMap::new(),
            row: Row { name: r.get(3), attractions: r.get(4), inclusions: r.get(5), private: r.get(6), access: r.get(7), minutes: r.get(8) } });
    }
    for r in tx.query("SELECT listing_id, supplier, version, deleted, data, city, position, last_job, product_id, match_prob, linked_by FROM supplier_listing
            WHERE city = ANY($1)", &[&cities])? {
        let id: String = r.get(0);
        let l = Listing { sup: r.get(1), version: r.get(2), deleted: r.get(3), data: r.get(4), city: r.get(5), pos: r.get(6), job: r.get(7), product: r.get(8),
                          prob: r.get(9), by: r.get(10), parsed: None };
        let (live, product, sup) = (!l.deleted, l.product.clone(), l.sup.clone());
        p.listings.insert(id.clone(), l);
        if live {
            p.index_listing(&id);
            if let Some(h) = product { p.products.get_mut(&h).ok_or(format!("{id} is linked to {h}, which is in another city"))?.members.insert(sup, id.clone()); }
        }
    }
    for r in tx.query("SELECT r.plan_id, r.listing_id, r.version FROM rate_plan r JOIN supplier_listing l USING (listing_id) WHERE l.city = ANY($1)", &[&cities])? {
        p.plan_version.insert(r.get(0), (r.get(1), r.get(2)));
    }
    for r in tx.query("SELECT r.listing_id, r.product_id, coalesce(r.other_listing_id, ''), r.prob FROM review_queue r JOIN supplier_listing l USING (listing_id)
            WHERE r.decision IS NULL AND l.city = ANY($1) ORDER BY r.listing_id, r.prob DESC", &[&cities])? {
        p.reviews.entry(r.get(0)).or_default().push(Review { product: r.get(1), other: r.get(2), prob: r.get(3) });
    }
    for r in tx.query("SELECT listing_id, product_id FROM review_queue WHERE decision = 'different'", &[])? { p.rejected.insert((r.get(0), r.get(1))); }
    tx.commit()?;
    Ok(p)
}

/// Ok(false): another worker has taken the partition since; nothing was written.
pub fn save(db: &mut Client, p: &mut Part, offsets: [i64; 3], worker: &str) -> Res<bool> {
    p.enrich();
    let mut tx = db.transaction()?;
    let ok = tx.execute("UPDATE partition_state SET offsets = $3, worker = $4, updated_at = now() WHERE partition = $1 AND epoch = $2",
                        &[&p.partition, &p.epoch, &offsets.to_vec(), &worker])?;
    if ok == 0 { return Ok(false); }
    let d = &p.d;
    if !d.products.is_empty() {
        let (mut id, mut city, mut act, mut name, mut att, mut inc, mut pri, mut acc, mut min) = (vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![]);
        for h in &d.products {
            let x = &p.products[h];
            id.push(h); city.push(&x.city); act.push(x.active); name.push(if x.row.name.is_empty() { h.as_str() } else { x.row.name.as_str() });
            att.push(Value::from(x.row.attractions.clone()).to_string()); inc.push(Value::from(x.row.inclusions.clone()).to_string());
            pri.push(x.row.private); acc.push(if x.row.access.is_empty() { "standard" } else { x.row.access.as_str() }); min.push(x.row.minutes);
        }
        tx.execute("INSERT INTO product (product_id, city, active, name, attraction_ids, inclusions, private, access, minutes)
            SELECT i, c, a, n, ARRAY(SELECT jsonb_array_elements_text(t::jsonb)), ARRAY(SELECT jsonb_array_elements_text(u::jsonb)), p, x, m
            FROM unnest($1::text[], $2::text[], $3::bool[], $4::text[], $5::text[], $6::text[], $7::bool[], $8::text[], $9::int[]) u(i, c, a, n, t, u, p, x, m)
            ON CONFLICT (product_id) DO UPDATE SET active = EXCLUDED.active, name = EXCLUDED.name, attraction_ids = EXCLUDED.attraction_ids, inclusions = EXCLUDED.inclusions,
              private = EXCLUDED.private, access = EXCLUDED.access, minutes = EXCLUDED.minutes, updated_at = now()
            WHERE (product.active, product.name, product.attraction_ids, product.inclusions, product.private, product.access, product.minutes) IS DISTINCT FROM
              (EXCLUDED.active, EXCLUDED.name, EXCLUDED.attraction_ids, EXCLUDED.inclusions, EXCLUDED.private, EXCLUDED.access, EXCLUDED.minutes)",
            &[&id, &city, &act, &name, &att, &inc, &pri, &acc, &min])?;
    }
    if !d.gone.is_empty() {                                    // moved to another worker's city: only remove the row if that worker has not taken it yet
        let (gone, cities): (Vec<&String>, Vec<&String>) = (d.gone.iter().collect(), p.index.keys().collect());
        tx.execute("DELETE FROM review_queue WHERE decision IS NULL AND listing_id = ANY($1)", &[&gone])?;
        tx.execute("DELETE FROM supplier_listing WHERE listing_id = ANY($1) AND city = ANY($2)", &[&gone, &cities])?;
    }
    if !d.listings.is_empty() {
        let (mut id, mut sup, mut ver, mut del, mut data, mut city, mut pos, mut job, mut prod, mut prob, mut by, mut parsed) =
            (vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![], vec![]);
        for i in &d.listings {
            let l = &p.listings[i];
            id.push(i); sup.push(&l.sup); ver.push(l.version); del.push(l.deleted); data.push(l.data.to_string()); city.push(&l.city);
            pos.push(l.pos); job.push(l.job); prod.push(l.product.as_ref()); prob.push(l.prob); by.push(l.by.as_ref());
            parsed.push(l.parsed.as_ref().filter(|_| !l.deleted).map(|x| x.to_json().to_string()));
        }
        tx.execute("INSERT INTO supplier_listing (listing_id, supplier, version, deleted, data, city, position, last_job, product_id, match_prob, linked_by, parsed, matched_at)
            SELECT i, s, v, d, j::jsonb, c, p, o, h, m, b, x::jsonb, CASE WHEN h IS NOT NULL THEN now() END
            FROM unnest($1::text[], $2::text[], $3::int[], $4::bool[], $5::text[], $6::text[], $7::bigint[], $8::bigint[], $9::text[], $10::float8[], $11::text[], $12::text[])
              u(i, s, v, d, j, c, p, o, h, m, b, x)
            ON CONFLICT (listing_id) DO UPDATE SET supplier = EXCLUDED.supplier, version = EXCLUDED.version, deleted = EXCLUDED.deleted, data = EXCLUDED.data, city = EXCLUDED.city,
              position = EXCLUDED.position, last_job = EXCLUDED.last_job, product_id = EXCLUDED.product_id, match_prob = EXCLUDED.match_prob, linked_by = EXCLUDED.linked_by,
              parsed = EXCLUDED.parsed, received_at = now(),
              matched_at = CASE WHEN supplier_listing.product_id IS DISTINCT FROM EXCLUDED.product_id THEN EXCLUDED.matched_at ELSE supplier_listing.matched_at END",
            &[&id, &sup, &ver, &del, &data, &city, &pos, &job, &prod, &prob, &by, &parsed])?;
    }
    if !d.plans_dropped.is_empty() {
        tx.execute("DELETE FROM rate_plan WHERE listing_id = ANY($1)", &[&d.plans_dropped.iter().collect::<Vec<_>>()])?;
    }
    if !d.plans.is_empty() {
        let ps: Vec<_> = d.plans.values().collect();
        tx.execute("INSERT INTO rate_plan (plan_id, listing_id, option_id, supplier, version, priority, date_from, date_to, plan)
            SELECT i, l, o, s, v, p, f::date, t::date, j::jsonb FROM unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::int[], $6::bigint[], $7::text[], $8::text[], $9::text[])
              u(i, l, o, s, v, p, f, t, j)
            ON CONFLICT (plan_id) DO UPDATE SET listing_id = EXCLUDED.listing_id, option_id = EXCLUDED.option_id, version = EXCLUDED.version, priority = EXCLUDED.priority,
              date_from = EXCLUDED.date_from, date_to = EXCLUDED.date_to, plan = EXCLUDED.plan, updated_at = now()
            WHERE rate_plan.version < EXCLUDED.version OR (rate_plan.version = EXCLUDED.version AND rate_plan.plan <> EXCLUDED.plan)",
            &[&ps.iter().map(|x| &x.id).collect::<Vec<_>>(), &ps.iter().map(|x| &x.listing).collect::<Vec<_>>(), &ps.iter().map(|x| &x.option).collect::<Vec<_>>(),
              &ps.iter().map(|x| &x.sup).collect::<Vec<_>>(), &ps.iter().map(|x| x.version).collect::<Vec<_>>(), &ps.iter().map(|x| x.priority).collect::<Vec<_>>(),
              &ps.iter().map(|x| &x.from).collect::<Vec<_>>(), &ps.iter().map(|x| &x.to).collect::<Vec<_>>(), &ps.iter().map(|x| x.plan.to_string()).collect::<Vec<_>>()])?;
    }
    if !d.reviews.is_empty() {
        let ids: Vec<&String> = d.reviews.iter().collect();
        tx.execute("DELETE FROM review_queue WHERE decision IS NULL AND listing_id = ANY($1)", &[&ids])?;
        let (mut l, mut h, mut o, mut q) = (vec![], vec![], vec![], vec![]);
        for i in &ids { for r in p.reviews.get(*i).into_iter().flatten() { l.push(*i); h.push(&r.product); o.push(&r.other); q.push(r.prob); } }
        tx.execute("INSERT INTO review_queue (listing_id, product_id, other_listing_id, prob) SELECT * FROM unnest($1::text[], $2::text[], $3::text[], $4::float8[])
            ON CONFLICT DO NOTHING", &[&l, &h, &o, &q])?;
    }
    for j in &d.jobs { tx.execute("INSERT INTO sync_job_part (job_id, partition) SELECT id, $2 FROM sync_job WHERE id = $1 ON CONFLICT DO NOTHING", &[j, &p.partition])?; }
    for (t, off, payload) in &d.dead {
        tx.execute("INSERT INTO dead_event (topic, partition, kafka_offset, payload) VALUES ($1, $2, $3, $4) ON CONFLICT DO NOTHING", &[&crate::TOPICS[*t], &p.partition, off, payload])?;
    }
    tx.commit()?;
    p.offsets = offsets;
    p.d = Default::default();
    Ok(true)
}
