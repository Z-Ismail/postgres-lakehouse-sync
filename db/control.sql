-- What the sync knows about itself. The Iceberg catalog lives in the same database.
CREATE TABLE IF NOT EXISTS table_state (
  table_name text PRIMARY KEY,
  applied_pos bigint NOT NULL,
  snapshot_id bigint,
  state text NOT NULL DEFAULT 'running',
  reason text,
  updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS checks (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  table_name text NOT NULL,
  verdict text NOT NULL,           -- matches | wrong | unknown
  as_of timestamptz NOT NULL,      -- the moment in Postgres that was compared
  source_rows bigint,
  copy_rows bigint,
  missing bigint NOT NULL DEFAULT 0,
  leftover bigint NOT NULL DEFAULT 0,
  different bigint NOT NULL DEFAULT 0,
  repeated bigint NOT NULL DEFAULT 0,
  in_flight bigint NOT NULL DEFAULT 0,
  steps jsonb,
  reason text,
  source_ms bigint,
  took_ms bigint,
  finished_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS repairs (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  check_id bigint NOT NULL REFERENCES checks,
  table_name text NOT NULL,
  row_id bigint NOT NULL,
  kind text NOT NULL,              -- missing | leftover | different | repeated
  seen_lsn bigint,                 -- version of the copied row when it was compared
  new_lsn bigint NOT NULL,
  row_data jsonb,
  applied_at timestamptz
);
CREATE INDEX IF NOT EXISTS repairs_waiting ON repairs (table_name) WHERE applied_at IS NULL;
CREATE TABLE IF NOT EXISTS incidents (
  id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  kind text NOT NULL,
  detail text NOT NULL,
  at timestamptz NOT NULL DEFAULT now()
);
