-- What the Kafka + Rust sync adds to TBO's schema. Runs after schema.sql and the catalogue. Safe to run again.
\set ON_ERROR_STOP on
SET search_path TO :"schema";

-- one row per TBO city; the city decides the Kafka partition, and so which Rust worker owns it
CREATE TABLE IF NOT EXISTS city (
    city_id int PRIMARY KEY,                             -- partition = city_id mod number of partitions
    name    text NOT NULL UNIQUE,                        -- TBO's spelling
    aliases text[] NOT NULL DEFAULT '{}',                -- other spellings, and towns that belong to the same region
    lat     double precision,                            -- centre, to place hotels sent without a usable city name
    lon     double precision
);
INSERT INTO city (city_id, name, lat, lon)
    SELECT row_number() OVER (ORDER BY city) - 1, city, avg(lat), avg(lon) FROM hotel GROUP BY city ON CONFLICT DO NOTHING;
UPDATE city c SET aliases = a.al FROM (VALUES
    ('Bengaluru', ARRAY['bangalore', 'bengalooru']), ('New Delhi', ARRAY['delhi', 'delhi ncr', 'gurugram', 'gurgaon', 'noida', 'aerocity']),
    ('Mumbai', ARRAY['bombay', 'navi mumbai']), ('Kolkata', ARRAY['calcutta']), ('Chennai', ARRAY['madras']),
    ('Kochi', ARRAY['cochin', 'ernakulam'])) a(name, al) WHERE c.name = a.name;

ALTER TABLE hotel            ADD COLUMN IF NOT EXISTS active boolean NOT NULL DEFAULT true;   -- false: a merge-made hotel no supplier lists any more
ALTER TABLE hotel            ADD COLUMN IF NOT EXISTS own jsonb;                                -- catalogue hotels: TBO's own values, before suppliers fill the gaps
UPDATE hotel SET own = jsonb_build_object('name', name, 'chain', chain, 'address', address, 'locality', locality, 'lat', lat, 'lon', lon, 'phone', phone, 'stars', stars)
    WHERE source = 'catalogue' AND own IS NULL;
ALTER TABLE room_type        ADD COLUMN IF NOT EXISTS source text NOT NULL DEFAULT 'catalogue';
ALTER TABLE supplier_listing ADD COLUMN IF NOT EXISTS city text;                              -- TBO city: which worker owns the row
ALTER TABLE supplier_listing ADD COLUMN IF NOT EXISTS position bigint NOT NULL DEFAULT 0;     -- supplier change-log position of the last change
ALTER TABLE supplier_listing ADD COLUMN IF NOT EXISTS last_job bigint;                        -- last dump that contained it
CREATE INDEX IF NOT EXISTS supplier_listing_city ON supplier_listing (city);
CREATE INDEX IF NOT EXISTS supplier_listing_job ON supplier_listing (last_job);

-- one row per Kafka partition. Written in the same transaction as the hotels, so a message is applied exactly once:
-- the epoch fences off a worker that lost the partition, the offsets say which messages are already in the database.
CREATE TABLE IF NOT EXISTS partition_state (
    partition  int PRIMARY KEY,
    epoch      bigint NOT NULL DEFAULT 0,
    offsets    bigint[] NOT NULL DEFAULT '{0,0,0}',      -- next offset of supplier.stream, supplier.batch, supplier.db
    worker     text,
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- "merge database" jobs
CREATE TABLE IF NOT EXISTS sync_job (
    id          bigserial PRIMARY KEY,
    supplier    text NOT NULL REFERENCES supplier,
    state       text NOT NULL DEFAULT 'queued',          -- queued | reading | publishing | confirm_removals | merging | done | failed | cancelled
    position    bigint,                                  -- change-log position the dump was taken at
    hotels      int,
    offers      int,
    removals    int,                                     -- hotels TBO has from this supplier that the dump does not contain
    error       text,
    created_at  timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz,
    finished_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS sync_job_one_per_supplier ON sync_job (supplier) WHERE state NOT IN ('done', 'failed', 'cancelled');
CREATE TABLE IF NOT EXISTS sync_job_part (               -- a partition that has applied the whole dump
    job_id bigint REFERENCES sync_job ON DELETE CASCADE, partition int, PRIMARY KEY (job_id, partition)
);

-- what TBO knew about each hotel when "Merge" was pressed (the before / after page)
CREATE TABLE IF NOT EXISTS merge_snapshot (
    job_id bigint REFERENCES sync_job ON DELETE CASCADE, tbo_hotel_id text, data jsonb NOT NULL, PRIMARY KEY (job_id, tbo_hotel_id)
);

-- the ingestor's own state
CREATE TABLE IF NOT EXISTS feed_position (
    supplier text, kind text, position bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (supplier, kind)
);
CREATE TABLE IF NOT EXISTS listing_route (               -- which city each supplier hotel went to (prices and deletes carry no city)
    listing_id text PRIMARY KEY, supplier text NOT NULL, city text NOT NULL, version int NOT NULL, position bigint NOT NULL,
    deleted boolean NOT NULL DEFAULT false, rooms text[] NOT NULL DEFAULT '{}'
);
CREATE TABLE IF NOT EXISTS held_event (                  -- events for a hotel not seen yet; sent once it arrives
    id bigserial PRIMARY KEY, supplier text NOT NULL, waiting_for text NOT NULL, kind text NOT NULL, position bigint, msg jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS dead_event (                  -- messages a worker could not read, kept for inspection
    topic text, partition int, kafka_offset bigint, payload text, at timestamptz DEFAULT now(), PRIMARY KEY (topic, partition, kafka_offset)
);
CREATE TABLE IF NOT EXISTS photo_todo (tbo_hotel_id text PRIMARY KEY REFERENCES hotel, requested_at timestamptz NOT NULL DEFAULT now());
CREATE TABLE IF NOT EXISTS photo_hash (file text PRIMARY KEY, h bigint[] NOT NULL);

-- ------------------------------------------------------------------ bookings, and what they say about each supplier
CREATE TABLE IF NOT EXISTS booking_event (               -- past bookings (loaded from booking_events.csv) and every booking made here
    event_id text PRIMARY KEY, ts timestamptz NOT NULL DEFAULT now(), supplier text NOT NULL, vertical text NOT NULL,
    response_ms int, status text NOT NULL,               -- confirmed | failed | timeout
    price_changed_at_recheck boolean, price_change_pct real
);
CREATE INDEX IF NOT EXISTS booking_event_supplier ON booking_event (supplier);
CREATE TABLE IF NOT EXISTS booking (
    booking_key text PRIMARY KEY,                        -- made by the browser: the same key can never book twice
    state text NOT NULL,                                 -- booking | confirmed | failed | unknown (the supplier did not answer)
    tbo_hotel_id text, offer_id text, supplier text, total_inr numeric(12, 2), supplier_ref text, detail jsonb,
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);

-- ------------------------------------------------------------------ sightseeing
CREATE TABLE IF NOT EXISTS attraction (                  -- TBO's list of places (Wikidata and OpenStreetMap names)
    attraction_id text PRIMARY KEY, name text NOT NULL, other_name text, country text, city text NOT NULL, lat double precision, lon double precision, category text
);
CREATE TABLE IF NOT EXISTS tour (                        -- one row per different product, whoever sells it
    tour_id text PRIMARY KEY, city text NOT NULL, title text NOT NULL, attraction_ids text[] NOT NULL, inclusions text[] NOT NULL,
    private boolean NOT NULL, access text NOT NULL, minutes int, active boolean NOT NULL DEFAULT true
);
CREATE INDEX IF NOT EXISTS tour_city ON tour (city);
CREATE TABLE IF NOT EXISTS tour_supplier (code text PRIMARY KEY, name text NOT NULL, base_url text NOT NULL, merged_at timestamptz, note text);
CREATE TABLE IF NOT EXISTS tour_listing (                -- each supplier's tour as sent, what we read in it, and the product it is
    listing_id text PRIMARY KEY, supplier text NOT NULL, data jsonb NOT NULL, parsed jsonb NOT NULL,
    tour_id text REFERENCES tour, note text              -- note: why it is not linked
);
CREATE INDEX IF NOT EXISTS tour_listing_tour ON tour_listing (tour_id);
CREATE TABLE IF NOT EXISTS tour_offer (
    listing_id text PRIMARY KEY REFERENCES tour_listing ON DELETE CASCADE, total_inr numeric(12, 2) NOT NULL,       -- 2 adults, taxes included
    free_cancel_h int, pay_later boolean NOT NULL, updated_at timestamptz NOT NULL DEFAULT now()
);

SELECT NOT EXISTS (SELECT 1 FROM attraction) AS empty \gset
\if :empty
    \cd :catalogue
    \copy attraction FROM 'attractions.csv' WITH (FORMAT csv, HEADER true)
    \copy booking_event FROM 'booking_events.csv' WITH (FORMAT csv, HEADER true)
\endif
