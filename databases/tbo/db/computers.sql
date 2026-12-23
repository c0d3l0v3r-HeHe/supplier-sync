-- Other computers of the local network that run sync workers for this system, through their node agent (node-agent/).
-- Safe to run again (setup.sh runs it; the console runs it before it first uses the table).
CREATE TABLE IF NOT EXISTS computer (
    id         serial PRIMARY KEY,
    address    text NOT NULL UNIQUE,                     -- host:port of its node agent (port 8870)
    agent_id   text,
    name       text,
    token      text,                                     -- given by the agent when the 6-digit code was right; NULL: not paired
    workers    int NOT NULL DEFAULT 0,                   -- how many workers this system asks it for (its owner may allow fewer)
    info       jsonb NOT NULL DEFAULT '{}',              -- what it said about itself: system, cores, memory
    added_at   timestamptz NOT NULL DEFAULT now(),
    last_seen  timestamptz
);
-- Agents that call this computer (the default; mode 'outbound'): address is 'agent:<id>', the agent proves itself with a key
-- (only its hash is kept) and, once its admin typed the right code, with its token.
ALTER TABLE computer ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'inbound';   -- 'outbound': it calls in; 'inbound': this computer calls it
ALTER TABLE computer ADD COLUMN IF NOT EXISTS key_hash text;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS code_hash text;                         -- sha256 of '<agent id>:<code>' it shows
ALTER TABLE computer ADD COLUMN IF NOT EXISTS tries int NOT NULL DEFAULT 0;            -- wrong codes typed; 5: it must show a new one
ALTER TABLE computer ADD COLUMN IF NOT EXISTS new_code boolean NOT NULL DEFAULT false;
ALTER TABLE computer ADD COLUMN IF NOT EXISTS delivered boolean NOT NULL DEFAULT false; -- the token reached the agent
ALTER TABLE computer ADD COLUMN IF NOT EXISTS image_nonce int NOT NULL DEFAULT 0;      -- "send again": it downloads the image again
ALTER TABLE computer ADD COLUMN IF NOT EXISTS status jsonb;                            -- what it reported at its last call
