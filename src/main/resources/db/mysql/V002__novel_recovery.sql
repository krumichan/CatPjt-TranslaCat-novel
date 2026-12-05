CREATE TABLE IF NOT EXISTS novel_initial_attempt (
  cache_key VARCHAR(64) PRIMARY KEY, state VARCHAR(20) NOT NULL,
  errors_json LONGTEXT NOT NULL, completed_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS novel_repair (
  repair_id VARCHAR(36) PRIMARY KEY, cache_key VARCHAR(64) NOT NULL,
  actor_id BIGINT NOT NULL, request_key VARCHAR(100) NOT NULL,
  state VARCHAR(20) NOT NULL, targets_json LONGTEXT NOT NULL, results_json LONGTEXT NOT NULL,
  errors_json LONGTEXT NOT NULL, owner_token VARCHAR(36), fence BIGINT NOT NULL,
  lease_until BIGINT NOT NULL, trace_id VARCHAR(64) NOT NULL, created_at BIGINT NOT NULL,
  UNIQUE(actor_id,request_key)
);
CREATE TABLE IF NOT EXISTS novel_repair_target (
  cache_key VARCHAR(64) NOT NULL, segment_id VARCHAR(100) NOT NULL,
  repair_id VARCHAR(36) NOT NULL, PRIMARY KEY(cache_key,segment_id)
);
