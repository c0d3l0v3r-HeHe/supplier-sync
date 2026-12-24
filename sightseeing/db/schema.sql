-- The sightseeing schema, in TBO's database beside schema tbo. Safe to run again: the sightseeing ingestor, console and trainer
-- each run it when they start (under one advisory lock), so TBO's own setup scripts are not changed.
-- The design is the hotel side's (databases/tbo/db/schema_sync.sql): one partition per Kafka partition, rows and offsets saved in
-- one transaction with the partition's epoch.
SELECT pg_advisory_xact_lock(4712);
CREATE SCHEMA IF NOT EXISTS sightseeing;
SET LOCAL search_path TO sightseeing;

CREATE TABLE IF NOT EXISTS meta (k text PRIMARY KEY, v text);

-- the sightseeing suppliers, their feeds, and how far each was read
CREATE TABLE IF NOT EXISTS supplier (
    code text PRIMARY KEY, name text NOT NULL, base_url text, feeds jsonb NOT NULL DEFAULT '[]', enabled boolean NOT NULL DEFAULT true,
    added_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS sync_state (
    supplier text PRIMARY KEY, mode text, position bigint, updated_at timestamptz NOT NULL DEFAULT now(), last_error text
);

-- TBO's places (Wikidata and OpenStreetMap names), copied from tbo.attraction; tours are read against them
CREATE TABLE IF NOT EXISTS attraction (
    attraction_id text PRIMARY KEY, name text NOT NULL, other_name text, country text, city text NOT NULL, lat double precision,
    lon double precision, category text
);
INSERT INTO attraction SELECT attraction_id, name, other_name, country, city, lat, lon, category FROM tbo.attraction ON CONFLICT DO NOTHING;

-- one row per city with places; the city decides the Kafka partition, and so which worker owns its tours
CREATE TABLE IF NOT EXISTS city (
    city_id int PRIMARY KEY, name text NOT NULL UNIQUE, aliases text[] NOT NULL DEFAULT '{}', lat double precision, lon double precision
);
INSERT INTO city (city_id, name, lat, lon)
    SELECT row_number() OVER (ORDER BY city) - 1, city, avg(lat), avg(lon) FROM attraction GROUP BY city ON CONFLICT DO NOTHING;
UPDATE city c SET aliases = a.al FROM (VALUES
    ('Bengaluru', ARRAY['bangalore']), ('Mumbai', ARRAY['bombay']), ('Kolkata', ARRAY['calcutta']), ('Chennai', ARRAY['madras']),
    ('Kochi', ARRAY['cochin']), ('Delhi', ARRAY['new delhi']), ('Mysuru', ARRAY['mysore']), ('Varanasi', ARRAY['benares', 'banaras'])
    ) a(name, al) WHERE c.name = a.name AND c.aliases = '{}';

-- one row per Kafka partition, written in the same transaction as the tours: a message is applied exactly once
CREATE TABLE IF NOT EXISTS partition_state (
    partition int PRIMARY KEY, epoch bigint NOT NULL DEFAULT 0,
    offsets bigint[] NOT NULL DEFAULT '{0,0,0}',             -- next offset of tour.stream, tour.batch, tour.db
    worker text, updated_at timestamptz NOT NULL DEFAULT now()
);

-- "merge database" jobs
CREATE TABLE IF NOT EXISTS sync_job (
    id bigserial PRIMARY KEY, supplier text NOT NULL REFERENCES supplier,
    state text NOT NULL DEFAULT 'queued',                    -- queued | reading | publishing | confirm_removals | merging | done | failed | cancelled
    position bigint, tours int, rateplans int, removals int, error text,
    created_at timestamptz NOT NULL DEFAULT now(), published_at timestamptz, finished_at timestamptz
);
CREATE UNIQUE INDEX IF NOT EXISTS sync_job_one_per_supplier ON sync_job (supplier) WHERE state NOT IN ('done', 'failed', 'cancelled');
CREATE TABLE IF NOT EXISTS sync_job_part (job_id bigint REFERENCES sync_job ON DELETE CASCADE, partition int, PRIMARY KEY (job_id, partition));

-- the ingestor's own state
CREATE TABLE IF NOT EXISTS feed_position (
    supplier text, kind text, position bigint NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (supplier, kind)
);
CREATE TABLE IF NOT EXISTS listing_route (                 -- which city each tour went to (rate plans and deletes carry no city)
    listing_id text PRIMARY KEY, supplier text NOT NULL, city text NOT NULL, version int NOT NULL, position bigint NOT NULL,
    deleted boolean NOT NULL DEFAULT false
);
CREATE TABLE IF NOT EXISTS held_event (                    -- events for a tour not seen yet; sent once it arrives
    id bigserial PRIMARY KEY, supplier text NOT NULL, waiting_for text NOT NULL, kind text NOT NULL, position bigint, msg jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS dead_event (                    -- messages a worker could not read, kept for inspection
    topic text, partition int, kafka_offset bigint, payload text, at timestamptz DEFAULT now(), PRIMARY KEY (topic, partition, kafka_offset)
);

-- TBO's tours: one product per different tour, whoever sells it
CREATE TABLE IF NOT EXISTS product (
    product_id text PRIMARY KEY, city text NOT NULL, name text NOT NULL, attraction_ids text[] NOT NULL DEFAULT '{}',
    inclusions text[] NOT NULL DEFAULT '{}', private boolean NOT NULL DEFAULT false, access text NOT NULL DEFAULT 'standard', minutes int,
    active boolean NOT NULL DEFAULT true,                    -- false: no supplier sells it any more
    created_at timestamptz NOT NULL DEFAULT now(), updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS product_city ON product (city);
CREATE TABLE IF NOT EXISTS supplier_listing (              -- each supplier's tour as sent, what the worker read in it, and its product
    listing_id text PRIMARY KEY, supplier text NOT NULL, product_id text REFERENCES product, deleted boolean NOT NULL DEFAULT false,
    version int NOT NULL, city text NOT NULL, position bigint NOT NULL DEFAULT 0, last_job bigint,
    data jsonb NOT NULL,                                     -- {"tour": {...}, "options": [...]}
    linked_by text,                                          -- model | person | new (it started the product)
    parsed jsonb,                                            -- attractions, inclusions, private, access, minutes, ... (state.rs)
    match_prob double precision,                             -- null on a linked listing: it started the product, or a person linked it
    matched_at timestamptz, received_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS supplier_listing_product ON supplier_listing (product_id);
CREATE INDEX IF NOT EXISTS supplier_listing_city ON supplier_listing (city);
CREATE TABLE IF NOT EXISTS rate_plan (                     -- the suppliers' rate plans as last received; no row per date
    plan_id text PRIMARY KEY, listing_id text NOT NULL, option_id text NOT NULL, supplier text NOT NULL, version int NOT NULL,
    priority bigint NOT NULL, date_from date NOT NULL, date_to date NOT NULL, plan jsonb NOT NULL, updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS rate_plan_listing ON rate_plan (listing_id);
CREATE TABLE IF NOT EXISTS review_queue (                  -- matches a person has to decide: Same tour or Different tours
    listing_id text, product_id text, other_listing_id text, prob double precision NOT NULL,
    decision text, decided_at timestamptz, created_at timestamptz NOT NULL DEFAULT now(), PRIMARY KEY (listing_id, product_id)
);

-- tour matcher model versions (the sightseeing trainer). Version 1 is baked into the worker image; the active one is the last row
-- of model_activation, none meaning version 1
CREATE TABLE IF NOT EXISTS model_version (
    version int PRIMARY KEY, file text NOT NULL, origin text NOT NULL DEFAULT 'candidate', meta jsonb NOT NULL DEFAULT '{}',
    created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO model_version (version, file, origin) VALUES (1, 'builtin', 'shipped') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS model_activation (
    id bigserial PRIMARY KEY, version int NOT NULL REFERENCES model_version, by_whom text, at timestamptz NOT NULL DEFAULT now()
);
