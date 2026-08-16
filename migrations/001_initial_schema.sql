BEGIN;

DO $$
BEGIN
  CREATE EXTENSION IF NOT EXISTS pgcrypto;
EXCEPTION
  WHEN duplicate_object OR unique_violation THEN
    NULL;
END
$$;
CREATE TYPE health_state AS ENUM ('unknown', 'healthy', 'unhealthy');

CREATE TABLE endpoints (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  name text NOT NULL DEFAULT '' CHECK (char_length(name) <= 120),
  url text NOT NULL,
  normalized_url text NOT NULL UNIQUE,
  interval_seconds integer NOT NULL CHECK (interval_seconds BETWEEN 5 AND 86400),
  expected_status_code integer NOT NULL CHECK (expected_status_code BETWEEN 100 AND 599),
  enabled boolean NOT NULL DEFAULT true,
  disabled_at timestamptz,
  current_state health_state NOT NULL DEFAULT 'unknown',
  next_check_at timestamptz NOT NULL DEFAULT now(),
  last_checked_at timestamptz,
  lease_owner text,
  lease_token uuid,
  lease_until timestamptz,
  created_at timestamptz NOT NULL DEFAULT now(),
  updated_at timestamptz NOT NULL DEFAULT now(),
  CHECK ((lease_owner IS NULL AND lease_token IS NULL AND lease_until IS NULL)
      OR (lease_owner IS NOT NULL AND lease_token IS NOT NULL AND lease_until IS NOT NULL))
);

CREATE TABLE check_results (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  scheduled_for timestamptz NOT NULL,
  checked_at timestamptz NOT NULL,
  status_code integer,
  latency_ms bigint NOT NULL CHECK (latency_ms >= 0),
  state health_state NOT NULL CHECK (state <> 'unknown'),
  error_type text NOT NULL DEFAULT '',
  UNIQUE (endpoint_id, scheduled_for)
);

CREATE TABLE state_transitions (
  id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
  endpoint_id uuid NOT NULL REFERENCES endpoints(id) ON DELETE CASCADE,
  scheduled_for timestamptz NOT NULL,
  transitioned_at timestamptz NOT NULL,
  from_state health_state NOT NULL,
  to_state health_state NOT NULL,
  CHECK (from_state <> to_state),
  UNIQUE (endpoint_id, scheduled_for)
);

CREATE INDEX endpoints_due_idx ON endpoints (next_check_at, id) WHERE enabled = true;
CREATE INDEX check_results_history_idx ON check_results (endpoint_id, checked_at DESC, id DESC);
CREATE INDEX state_transitions_history_idx ON state_transitions (endpoint_id, transitioned_at DESC, id DESC);

COMMIT;
