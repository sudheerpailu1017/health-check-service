BEGIN;

CREATE INDEX check_results_retention_idx ON check_results (checked_at, id);
CREATE INDEX state_transitions_retention_idx ON state_transitions (transitioned_at, id);

COMMIT;
