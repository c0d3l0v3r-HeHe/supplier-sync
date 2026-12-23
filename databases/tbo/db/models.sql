-- Hotel model versions. Safe to run again (setup.sh runs it; the trainer runs it at start, for databases made before it existed).
-- Version 1 is the model baked into the worker image. The active version is the last row of model_activation; with no row,
-- version 1 is active, so an empty database always means "the shipped model".
CREATE TABLE IF NOT EXISTS model_version (
    version    int PRIMARY KEY,
    file       text NOT NULL,                            -- 'builtin' for version 1, else hotel_model_v<N>.json in the models volume
    origin     text NOT NULL DEFAULT 'candidate',        -- shipped | candidate (made by "Retrain")
    meta       jsonb NOT NULL DEFAULT '{}',              -- what it learnt from, thresholds, test scores
    created_at timestamptz NOT NULL DEFAULT now()
);
INSERT INTO model_version (version, file, origin) VALUES (1, 'builtin', 'shipped') ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS model_activation (            -- every switch, newest last: workers check it between batches
    id         bigserial PRIMARY KEY,
    version    int NOT NULL REFERENCES model_version,
    by_whom    text,
    at         timestamptz NOT NULL DEFAULT now()
);
