-- Go 版の独立スキーマ。サービス本体の起動時には自動実行しない。
CREATE TABLE IF NOT EXISTS novel_go_source_revision (
    source_key VARCHAR(160) NOT NULL,
    revision VARCHAR(64) NOT NULL,
    source_json LONGTEXT NOT NULL,
    fetched_at BIGINT NOT NULL,
    PRIMARY KEY (source_key, revision)
);
CREATE TABLE IF NOT EXISTS novel_go_source_current (
    source_key VARCHAR(160) PRIMARY KEY,
    revision VARCHAR(64) NOT NULL,
    fetched_at BIGINT NOT NULL,
    source_json LONGTEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS novel_go_catalog (
    catalog_key VARCHAR(512) COLLATE utf8mb4_bin PRIMARY KEY,
    body_json LONGTEXT NOT NULL,
    fetched_at BIGINT NOT NULL
);
CREATE TABLE IF NOT EXISTS novel_go_glossary (
    work_key VARCHAR(160) NOT NULL,
    actor_id BIGINT NOT NULL,
    target_language VARCHAR(8) NOT NULL,
    glossary_version VARCHAR(80) NOT NULL,
    terms_json LONGTEXT NOT NULL,
    PRIMARY KEY (work_key, actor_id, target_language)
);
CREATE TABLE IF NOT EXISTS novel_go_translation (
    cache_key CHAR(64) PRIMARY KEY,
    shared_key CHAR(64) NOT NULL,
    job_id VARCHAR(36) NOT NULL UNIQUE,
    source_key VARCHAR(160) NOT NULL,
    revision VARCHAR(64) NOT NULL,
    actor_id BIGINT NOT NULL,
    target_language VARCHAR(8) NOT NULL,
    glossary_version VARCHAR(80) NOT NULL,
    state VARCHAR(24) NOT NULL,
    fence BIGINT NOT NULL,
    lease_until BIGINT NOT NULL,
    event_sequence BIGINT NOT NULL,
    results_json LONGTEXT NOT NULL,
    errors_json LONGTEXT NOT NULL,
    INDEX idx_go_translation_shared (shared_key, state)
);
CREATE TABLE IF NOT EXISTS novel_go_idempotency (
    actor_id BIGINT NOT NULL,
    request_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    cache_key CHAR(64) NOT NULL,
    PRIMARY KEY (actor_id, request_key)
);
CREATE TABLE IF NOT EXISTS novel_go_audio_asset (
    identity_hash CHAR(64) PRIMARY KEY,
    state VARCHAR(16) NOT NULL,
    attempts INT NOT NULL,
    lease_until BIGINT NOT NULL,
    object_key VARCHAR(200) NOT NULL,
    checksum_sha256 CHAR(64) NOT NULL,
    byte_size INT NOT NULL,
    duration_seconds DOUBLE NOT NULL
);
CREATE TABLE IF NOT EXISTS novel_go_audio_publication (
    source_key VARCHAR(160) NOT NULL,
    revision VARCHAR(64) NOT NULL,
    voice VARCHAR(48) NOT NULL,
    PRIMARY KEY (source_key, revision, voice)
);
