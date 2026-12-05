-- Novel が所有する actor ロックと削除状態。各 actor の書き込みはこのロックを先に取る。
CREATE TABLE IF NOT EXISTS novel_go_actor_lock (
    actor_id BIGINT PRIMARY KEY
);
CREATE TABLE IF NOT EXISTS novel_go_deleted_actor (
    actor_id BIGINT PRIMARY KEY,
    operation_id VARCHAR(128) COLLATE utf8mb4_bin NOT NULL UNIQUE,
    completed BOOLEAN NOT NULL
);
CREATE TABLE IF NOT EXISTS novel_go_private_asset (
    identity_hash CHAR(64) PRIMARY KEY,
    actor_id BIGINT NOT NULL,
    state VARCHAR(16) NOT NULL,
    attempts INT NOT NULL,
    lease_until BIGINT NOT NULL,
    object_key VARCHAR(200) NOT NULL,
    checksum_sha256 CHAR(64) NOT NULL,
    byte_size INT NOT NULL,
    duration_seconds DOUBLE NOT NULL,
    INDEX idx_go_private_actor (actor_id)
);
CREATE TABLE IF NOT EXISTS novel_go_private_write (
    object_key VARCHAR(200) PRIMARY KEY,
    actor_id BIGINT NOT NULL,
    delete_after BIGINT NOT NULL,
    INDEX idx_go_private_clean (actor_id, delete_after)
);
CREATE TABLE IF NOT EXISTS novel_go_private_link (
    source_key VARCHAR(160) NOT NULL,
    revision CHAR(64) NOT NULL,
    actor_id BIGINT NOT NULL,
    segment_id VARCHAR(80) NOT NULL,
    language VARCHAR(8) NOT NULL,
    part_index INT NOT NULL,
    identity_hash CHAR(64) NOT NULL,
    translation_key CHAR(64) NULL,
    PRIMARY KEY (actor_id, source_key, revision, segment_id, language, part_index)
);
CREATE TABLE IF NOT EXISTS novel_go_catalog_snapshot (
    snapshot_id CHAR(36) PRIMARY KEY,
    actor_id BIGINT NOT NULL,
    platform VARCHAR(12) NOT NULL,
    selector_hash CHAR(64) NOT NULL,
    cancelled BOOLEAN NOT NULL,
    event_sequence BIGINT NOT NULL,
    trace_id CHAR(36) NOT NULL,
    source_fetch_ms BIGINT NOT NULL,
    selector_json TEXT NOT NULL,
    page_json LONGTEXT NOT NULL,
    INDEX idx_go_catalog_actor (actor_id)
);
CREATE TABLE IF NOT EXISTS novel_go_catalog_request (
    actor_id BIGINT NOT NULL,
    kind VARCHAR(6) NOT NULL,
    request_key VARCHAR(128) COLLATE utf8mb4_bin NOT NULL,
    target_key VARCHAR(128) NOT NULL,
    PRIMARY KEY (actor_id, kind, request_key)
);
CREATE TABLE IF NOT EXISTS novel_go_catalog_item (
    snapshot_id CHAR(36) NOT NULL,
    item_id VARCHAR(40) NOT NULL,
    cache_key CHAR(64) NOT NULL,
    source_json TEXT NOT NULL,
    terms_json TEXT NOT NULL,
    source_position INT NOT NULL,
    arrival_sequence BIGINT NOT NULL,
    cached BOOLEAN NOT NULL,
    PRIMARY KEY (snapshot_id, item_id),
    INDEX idx_go_catalog_cache (cache_key, snapshot_id)
);
CREATE TABLE IF NOT EXISTS novel_go_catalog_result (
    cache_key CHAR(64) PRIMARY KEY,
    state VARCHAR(12) NOT NULL,
    attempts INT NOT NULL,
    lease_until BIGINT NOT NULL,
    result_json LONGTEXT NOT NULL,
    error_code VARCHAR(80) NOT NULL
);
