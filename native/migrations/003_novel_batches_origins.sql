-- 実行中の差分だけを保持する。最終状態への遷移時に親行へ統合する。
CREATE TABLE IF NOT EXISTS novel_go_translation_batch (
    cache_key CHAR(64) NOT NULL,
    event_sequence BIGINT NOT NULL,
    actor_id BIGINT NOT NULL,
    results_json LONGTEXT NOT NULL,
    errors_json LONGTEXT NOT NULL,
    PRIMARY KEY (cache_key, event_sequence),
    INDEX idx_novel_batch_actor (actor_id)
);

-- 本文・利用者を含まない原題の索引。作品と回を別キーにしてページをまたいで再利用する。
CREATE TABLE IF NOT EXISTS novel_go_origin_title (
    origin_key VARCHAR(160) COLLATE utf8mb4_bin PRIMARY KEY,
    title TEXT NOT NULL,
    fetched_at BIGINT NOT NULL
);
