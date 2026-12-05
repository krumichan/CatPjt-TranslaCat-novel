CREATE TABLE IF NOT EXISTS novel_repair_diagnostics (
  repair_id VARCHAR(36) PRIMARY KEY, diagnostics_json LONGTEXT NOT NULL
);
