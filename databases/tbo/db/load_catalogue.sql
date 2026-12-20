-- Loads TBO's catalogue (catalogue/*.csv) into the schema, only if its hotel table is still empty.
-- psql variables: :schema, :catalogue (folder holding the CSV files)

\set ON_ERROR_STOP on
SET search_path TO :"schema";
SELECT count(*) = 0 AS empty FROM hotel \gset
\if :empty
    \cd :catalogue
    BEGIN;
    \copy hotel (tbo_hotel_id, name, chain, address, locality, city, lat, lon, phone, stars) FROM 'hotels.csv' WITH (FORMAT csv, HEADER true)
    \copy room_type (tbo_room_id, tbo_hotel_id, room_name, max_occupancy, size_m2) FROM 'rooms.csv' WITH (FORMAT csv, HEADER true)
    \copy photo (tbo_hotel_id, file, kind, width, height) FROM 'photos.csv' WITH (FORMAT csv, HEADER true)
    \copy amenity (tbo_hotel_id, amenity) FROM 'amenities.csv' WITH (FORMAT csv, HEADER true)
    INSERT INTO meta VALUES ('catalogue_loaded_at', now()::text) ON CONFLICT (k) DO UPDATE SET v = EXCLUDED.v;
    COMMIT;
    \echo 'catalogue loaded'
\else
    \echo 'catalogue already present: not loaded again'
\endif
SELECT (SELECT count(*) FROM hotel) AS hotels, (SELECT count(*) FROM room_type) AS room_types,
       (SELECT count(*) FROM photo) AS photos, (SELECT count(*) FROM amenity) AS amenities;
