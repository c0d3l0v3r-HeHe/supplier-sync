-- TBO database: TBO's own catalogue, and the tables the merge of supplier data writes into.
-- Everything lives in one schema (psql variable :schema, default tbo), so it never mixes with other tables in the
-- same database. Safe to run again: it only creates what is missing.
--
--   catalogue (loaded from catalogue/*.csv)    hotel, room_type, photo, amenity
--   merge targets (empty until the merge runs) supplier, supplier_listing, supplier_room, offer, review_queue, sync_state
--   meta                                       schema version and load times

\set ON_ERROR_STOP on
CREATE SCHEMA IF NOT EXISTS :"schema";
SET search_path TO :"schema";

CREATE TABLE IF NOT EXISTS meta (
    k text PRIMARY KEY,
    v text NOT NULL
);
INSERT INTO meta VALUES ('schema_version', '1') ON CONFLICT (k) DO NOTHING;

-- ------------------------------------------------------------------ TBO's hotels (the master record)
CREATE TABLE IF NOT EXISTS hotel (
    tbo_hotel_id text PRIMARY KEY,                    -- TBO-00001 ...; hotels created by the merge get new ids
    name         text NOT NULL,
    chain        text,
    address      text,
    locality     text,
    city         text NOT NULL,
    lat          double precision,
    lon          double precision,
    phone        text,
    stars        real,
    source       text NOT NULL DEFAULT 'catalogue',   -- catalogue | merge (first seen at a supplier)
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS hotel_city ON hotel (city);

CREATE TABLE IF NOT EXISTS room_type (
    tbo_room_id   text PRIMARY KEY,                   -- TBO-00001-R01 ...
    tbo_hotel_id  text NOT NULL REFERENCES hotel ON DELETE CASCADE,
    room_name     text NOT NULL,                      -- standard style: "Deluxe Room, 1 King Bed, Sea View"
    max_occupancy int,
    size_m2       real
);
CREATE INDEX IF NOT EXISTS room_type_hotel ON room_type (tbo_hotel_id);

CREATE TABLE IF NOT EXISTS photo (
    tbo_hotel_id text NOT NULL REFERENCES hotel ON DELETE CASCADE,
    file         text NOT NULL,                       -- path only; the image files stay outside the database
    kind         text,                                -- facade | room | lobby | pool | restaurant
    width        int,
    height       int,
    source       text NOT NULL DEFAULT 'catalogue',   -- catalogue, or the supplier code it came from
    PRIMARY KEY (tbo_hotel_id, file)
);

CREATE TABLE IF NOT EXISTS amenity (
    tbo_hotel_id text NOT NULL REFERENCES hotel ON DELETE CASCADE,
    amenity      text NOT NULL,
    source       text NOT NULL DEFAULT 'catalogue',
    PRIMARY KEY (tbo_hotel_id, amenity)
);

-- ------------------------------------------------------------------ suppliers and what they sent (merge targets)
CREATE TABLE IF NOT EXISTS supplier (
    code     text PRIMARY KEY,                        -- A, B, C
    name     text NOT NULL,
    base_url text,                                    -- the service root (its / answers who it is)
    enabled  boolean NOT NULL DEFAULT true,
    feeds    jsonb NOT NULL DEFAULT '[]',             -- what it provides: [{"kind": "db"|"batch"|"stream", "url": "..."}]
    mapping  jsonb                                    -- its fields -> TBO columns: {"links": [{"tbo": "hotel.name", "src": "upsert:hotel.name", ...}]}
);
ALTER TABLE supplier ADD COLUMN IF NOT EXISTS feeds jsonb NOT NULL DEFAULT '[]';
ALTER TABLE supplier ADD COLUMN IF NOT EXISTS mapping jsonb;
-- starts empty: suppliers are added from the dashboard (Suppliers -> Add supplier)

CREATE TABLE IF NOT EXISTS supplier_listing (
    listing_id   text PRIMARY KEY,                    -- the supplier's own id, e.g. C-00002
    supplier     text NOT NULL REFERENCES supplier,
    version      int NOT NULL,                        -- older or equal versions are ignored
    deleted      boolean NOT NULL DEFAULT false,      -- kept as a tombstone, so a late update cannot revive it
    data         jsonb NOT NULL,                      -- the hotel exactly as the supplier sent it
    tbo_hotel_id text REFERENCES hotel,               -- which TBO hotel it was matched to (null: not yet)
    match_prob   real,                                -- the matcher's score for that link
    matched_at   timestamptz,
    received_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS supplier_listing_hotel ON supplier_listing (tbo_hotel_id);

CREATE TABLE IF NOT EXISTS supplier_room (
    room_listing_id text PRIMARY KEY,                 -- e.g. C-00002-R00011
    listing_id      text NOT NULL REFERENCES supplier_listing ON DELETE CASCADE,
    supplier        text NOT NULL,
    room_name       text NOT NULL,                    -- as the supplier wrote it: "DLX KNG SV"
    tbo_room_id     text REFERENCES room_type         -- which TBO room type it was mapped to
);
CREATE INDEX IF NOT EXISTS supplier_room_listing ON supplier_room (listing_id);

CREATE TABLE IF NOT EXISTS offer (
    offer_id        text PRIMARY KEY,
    room_listing_id text NOT NULL,
    supplier        text NOT NULL,
    version         int NOT NULL,
    raw             jsonb NOT NULL,                   -- the offer as the supplier sent it
    total_inr       numeric(12, 2),                   -- converted: total for the stay, in INR, taxes included
    board           text,                             -- RO | BB | HB | FB | AI
    free_cancel_h   int,                              -- free cancellation until this many hours before check-in
    pay_at_hotel    boolean,
    available       boolean,
    rooms_left      int,
    updated_at      timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS offer_room ON offer (room_listing_id);

CREATE TABLE IF NOT EXISTS review_queue (                -- unsure matches, for a person to decide
    listing_id   text NOT NULL,
    tbo_hotel_id text NOT NULL,
    prob         real NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    decision     text,                                -- null (open) | same | different
    decided_at   timestamptz,
    PRIMARY KEY (listing_id, tbo_hotel_id)
);

CREATE TABLE IF NOT EXISTS sync_state (                  -- how far TBO has read each supplier
    supplier   text PRIMARY KEY REFERENCES supplier,
    mode       text,                                  -- db | batch | stream (last used)
    position   bigint NOT NULL DEFAULT 0,             -- the supplier's change-log position read up to
    updated_at timestamptz NOT NULL DEFAULT now(),
    last_error text
);
