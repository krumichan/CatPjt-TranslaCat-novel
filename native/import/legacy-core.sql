-- 既存 Core が唯一の書込先である間に固定したスナップショットを複製する。
-- 呼出側は対象表が空であること、原本に処理中ジョブがないことを確認する。
-- 最終比較と COMMIT は呼出側が同じ接続で行う。原本に対する更新は行わない。
SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ZERO_DATE,NO_ZERO_IN_DATE,ERROR_FOR_DIVISION_BY_ZERO,NO_ENGINE_SUBSTITUTION';
BEGIN OPTIMISTIC;

-- 共有完了行の対応を維持する。共有していない部分完了行には専用の衝突しないキーを割り当てる。
INSERT INTO translacat_novel.novel_go_translation
    (cache_key, shared_key, job_id, source_key, revision, actor_id, target_language, glossary_version,
     state, fence, lease_until, event_sequence, results_json, errors_json)
SELECT job.cache_key, COALESCE(binding.shared_key, SHA2(CONCAT('legacy-unshared:', job.cache_key), 256)),
    job.job_id, job.source_key, job.revision, job.actor_id, job.target_language, 'empty-v1',
    job.state, job.fence, 0, job.event_sequence, job.result_json, job.errors_json
FROM translacat.novel_translation_job AS job
LEFT JOIN translacat.novel_translation_shared_job AS binding ON binding.cache_key = job.cache_key;

INSERT INTO translacat_novel.novel_go_idempotency (actor_id, request_key, cache_key)
SELECT actor_id, request_key, cache_key FROM translacat.novel_idempotency;

-- フェンスと所有者は元の番号を使用し、READY の R2 キーは新しく書き込まない。
INSERT INTO translacat_novel.novel_go_private_asset
    (identity_hash, actor_id, state, attempts, lease_until, object_key, checksum_sha256, byte_size, duration_seconds)
SELECT identity_hash, actor_id, state, attempt_count, 0, COALESCE(object_key, ''), COALESCE(checksum_sha256, ''),
    COALESCE(bytes, 0), COALESCE(duration_seconds, 0)
FROM translacat.novel_audio_asset
WHERE actor_id > 0 AND audio_format = 'wav';

INSERT INTO translacat_novel.novel_go_private_link
    (source_key, revision, actor_id, segment_id, language, part_index, identity_hash, translation_key)
SELECT link.source_key, link.source_revision, link.actor_id, link.segment_id, link.language, link.part_index,
    asset.identity_hash, link.translation_cache_key
FROM translacat.novel_audio_segment_link AS link
JOIN translacat.novel_audio_asset AS asset ON asset.asset_id = link.asset_id AND asset.actor_id = link.actor_id
WHERE asset.actor_id > 0 AND asset.audio_format = 'wav';

-- 削除時は現行キーと書込履歴の両方を収集する。消去キューに載せず、所属だけを引き継ぐ。
INSERT INTO translacat_novel.novel_go_private_write (object_key, actor_id, delete_after)
SELECT object_key, actor_id, 0
FROM translacat.novel_audio_asset
WHERE actor_id > 0 AND audio_format = 'wav' AND state = 'READY' AND object_key IS NOT NULL
UNION DISTINCT
SELECT CONCAT('novel/audio/v1/', ledger.identity_hash, '/', ledger.attempt, '.wav'), ledger.user_id, 0
FROM translacat.novel_audio_object_write AS ledger
JOIN translacat.novel_audio_asset AS asset
    ON asset.identity_hash = ledger.identity_hash AND asset.actor_id = ledger.user_id
WHERE ledger.user_id > 0 AND asset.audio_format = 'wav';

-- 以前のスナップショット ID、版、取消と再送キーを維持する。
INSERT INTO translacat_novel.novel_go_catalog_snapshot
    (snapshot_id, actor_id, platform, selector_hash, cancelled, event_sequence, trace_id,
     source_fetch_ms, selector_json, page_json)
SELECT snapshot_id, actor_id, platform, selector_hash, cancelled, event_sequence, trace_id,
    COALESCE(JSON_EXTRACT(source_json, '$.sourceFetchMs') + 0, 0), selector_json,
    COALESCE(JSON_UNQUOTE(JSON_EXTRACT(source_json, '$.pageInfo')), '{}')
FROM translacat.novel_catalog_snapshot;

INSERT INTO translacat_novel.novel_go_catalog_request (actor_id, kind, request_key, target_key)
SELECT actor_id, 'start', request_key, snapshot_id FROM translacat.novel_catalog_snapshot
UNION ALL
SELECT actor_id, 'retry', request_key, target_key FROM translacat.novel_catalog_retry;

INSERT INTO translacat_novel.novel_go_catalog_result (cache_key, state, attempts, lease_until, result_json, error_code)
SELECT cache_key, state, attempt_count, 0, result_json, COALESCE(error_code, '')
FROM translacat.novel_catalog_translation;

-- 順位と表示順は共有翻訳行ではなく、各スナップショットの原本カードから取得する。
-- まだ届いていない原本カードの NULL は Go の未到着値 0 に合わせる。
INSERT INTO translacat_novel.novel_go_catalog_item
    (snapshot_id, item_id, cache_key, source_json, terms_json, source_position, arrival_sequence, cached)
SELECT item.snapshot_id, item.item_id, item.cache_key,
    JSON_UNQUOTE(JSON_EXTRACT(snapshot.source_json, CONCAT('$.cards[', item.source_position, ']'))),
    result.glossary_json, item.source_position, COALESCE(item.arrival_sequence, 0), item.cached
FROM translacat.novel_catalog_item AS item
JOIN translacat.novel_catalog_snapshot AS snapshot ON snapshot.snapshot_id = item.snapshot_id
JOIN translacat.novel_catalog_translation AS result ON result.cache_key = item.cache_key;

