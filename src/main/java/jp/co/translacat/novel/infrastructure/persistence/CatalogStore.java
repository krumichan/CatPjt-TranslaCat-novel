package jp.co.translacat.novel.infrastructure.persistence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.domain.CatalogModels;
import jp.co.translacat.novel.domain.CatalogExecutionBudget;
import jp.co.translacat.novel.domain.NovelProblem;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/** 작품 번역은 위치와 독립적으로 저장하고 목록마다 도착 순서를 영속화한다. */
@Repository
public class CatalogStore {
    private final JdbcTemplate jdbc;
    private final ObjectMapper mapper;
    private final TransactionTemplate transaction;
    private static final TypeReference<Map<String, String>> STRINGS = new TypeReference<>() {};

    /** JDBC와 저장 JSON 코덱을 연결한다. 목록·카드·도착 시퀀스를 함께 바꾸는 호출에 트랜잭션을 사용한다. */
    public CatalogStore(JdbcTemplate jdbc, ObjectMapper mapper, PlatformTransactionManager manager) {
        this.jdbc = jdbc;
        this.mapper = mapper;
        this.transaction = new TransactionTemplate(manager);
    }

    public record Prepared(String cacheKey, String revision, String policy, CatalogModels.SourceCard source,
            Map<String, String> glossary) {}
    public record Work(String cacheKey, long actor, String language, CatalogModels.SourceCard source,
            Map<String, String> glossary, String owner, long fence, String traceId) {}
    private record Page(String id, long actor, CatalogModels.Selector selector, CatalogModels.SourcePage source,
            boolean cancelled, long sequence, String traceId, String selectorHash) {}

    /**
     * 사용자의 검색 조건과 원문으로 목록 스냅샷을 등록한다. 동일 요청 키와 동일 조건은 기존 ID를 반환한다.
     * 같은 키로 조건을 바꾸면 충돌을 반환한다. 완성된 번역은 새 작업 없이 해당 목록에 연결된다.
     */
    public synchronized String create(long actor, String platform, String requestKey, String selectorHash,
            CatalogModels.Selector selector, CatalogModels.SourcePage source, List<Prepared> prepared, String traceId) {
        // 새 목록을 만들기 전에 사용자별 요청 키를 확인한다. 조건이 다른 요청을 기존 목록에 연결하지 않는다.
        var existing = jdbc.query(
                "SELECT snapshot_id,selector_hash FROM novel_catalog_snapshot WHERE actor_id=? AND request_key=?",
                (row, index) -> Map.entry(row.getString(1), row.getString(2)), actor, requestKey);
        if (!existing.isEmpty()) {
            if (!existing.getFirst().getValue().equals(selectorHash))
                throw new NovelProblem("IDEMPOTENCY_CONFLICT", 409);
            return existing.getFirst().getKey();
        }

        // 목록 생성과 item 연결은 한 transaction이다. unique key는 다른 프로세스의 중복 명령도 막는다.
        String id = UUID.randomUUID().toString();
        try {
            transaction.executeWithoutResult(status -> {
                jdbc.update(
                        "INSERT INTO novel_catalog_snapshot(snapshot_id,actor_id,platform,selector_hash,selector_json,source_json,request_key,cancelled,event_sequence,trace_id,created_at) VALUES(?,?,?,?,?,?,?,FALSE,0,?,?)",
                        id, actor, platform, selectorHash, json(selector), json(source), requestKey, traceId,
                        System.currentTimeMillis());

                // 목록 행이 만들어진 뒤 작품별 결과 행을 연결한다. 새로 삽입한 작품만 대상 언어에 맞게 상태를 초기화한다.
                for (Prepared item : prepared) {
                    var states = jdbc.query("SELECT state FROM novel_catalog_translation WHERE cache_key=?",
                            (row, index) -> row.getString(1), item.cacheKey());
                    boolean cached = !states.isEmpty() && "READY".equals(states.getFirst());
                    if (states.isEmpty()) {
                        boolean original = selector.language().equals("ja");
                        try {
                            jdbc.update(
                                    "INSERT INTO novel_catalog_translation(cache_key,actor_id,platform,work_id,source_revision,language,policy_identity,source_json,glossary_json,state,result_json,trace_id,diagnostics_json,updated_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                    item.cacheKey(), actor, platform, item.source().identifier(), item.revision(),
                                    selector.language(), item.policy(), json(item.source()), json(item.glossary()),
                                    original ? "READY" : "PENDING", json(original ? item.source().text() : Map.of()),
                                    traceId, "{}", System.currentTimeMillis());
                        } catch (DuplicateKeyException race) {
                            // 다른 목록이 같은 작품을 먼저 등록했다. 동일 cache key만 연결한다.
                        }
                    }
                    jdbc.update(
                            "INSERT INTO novel_catalog_item(snapshot_id,item_id,cache_key,actual_rank,source_position,cached) VALUES(?,?,?,?,?,?)",
                            id, item.source().identifier(), item.cacheKey(), item.source().rank(),
                            item.source().sourcePosition(), cached);
                }

                // 준비된 캐시는 작업 제출 전에 먼저 도착 처리한다. 실제 rank로 정렬하지 않는다.
                for (Prepared item : prepared) {
                    String state = jdbc.queryForObject("SELECT state FROM novel_catalog_translation WHERE cache_key=?",
                            String.class, item.cacheKey());
                    if (List.of("READY", "FAILED").contains(state))
                        publishToSnapshot(id, item.cacheKey());
                }
            });
        } catch (DuplicateKeyException race) {
            return create(actor, platform, requestKey, selectorHash, selector, source, prepared, traceId);
        }
        return id;
    }

    /** 소유한 목록 중 취소되지 않은 대기 카드의 작업 키를 원문 순서로 반환한다. 목록이 없으면 미발견 오류가 발생한다. */
    public List<String> pending(long actor, String snapshotId) {
        page(actor, snapshotId);
        return jdbc.query(
                "SELECT t.cache_key FROM novel_catalog_item i JOIN novel_catalog_translation t ON t.cache_key=i.cache_key JOIN novel_catalog_snapshot s ON s.snapshot_id=i.snapshot_id WHERE i.snapshot_id=? AND s.cancelled=FALSE AND t.state='PENDING' ORDER BY i.source_position",
                (row, index) -> row.getString(1), snapshotId);
    }

    /** 공유 작업의 실행권을 획득하면 작업 입력과 소유권 값을 반환한다. 구독이 끊겼거나 실행할 수 없는 상태면 null이다. */
    public synchronized Work claim(String key, long deadlineMs) {
        return transaction.execute(status -> claimInTransaction(key, deadlineMs));
    }

    // 현재 구독을 확인한 뒤 대기 행 하나만 횟수와 실행권을 갱신한다. 성공한 경우에만 작업 입력을 읽어 호출자에게 넘긴다.
    private Work claimInTransaction(String key, long deadlineMs) {
        // 소비자가 없어진 대기 작업은 provider를 시작하지 않는다.
        if (subscribers(key) == 0)
            return null;

        String owner = UUID.randomUUID().toString();
        int changed = jdbc.update(
                "UPDATE novel_catalog_translation SET state='RUNNING',owner_token=?,fence=fence+1,lease_until=?,attempt_count=attempt_count+1,updated_at=? WHERE cache_key=? AND state='PENDING' AND attempt_count<3",
                owner, System.currentTimeMillis() + deadlineMs, System.currentTimeMillis(), key);
        if (changed == 0)
            return null;

        // 실행권 전환을 다음 화면 조회에서 볼 수 있게 시퀀스를 갱신한 뒤 새 실행권이 든 작업을 읽는다.
        publish(key);
        return jdbc.queryForObject("SELECT * FROM novel_catalog_translation WHERE cache_key=?",
                (row, index)
                        -> new Work(key, row.getLong("actor_id"), row.getString("language"),
                                read(row.getString("source_json"), CatalogModels.SourceCard.class),
                                strings(row.getString("glossary_json")), owner, row.getLong("fence"),
                                row.getString("trace_id")),
                key);
    }

    /** 해당 작품 번역을 참조하는 취소되지 않은 목록 항목 수를 반환한다. */
    public int subscribers(String key) {
        Integer count = jdbc.queryForObject(
                "SELECT COUNT(*) FROM novel_catalog_item i JOIN novel_catalog_snapshot s ON s.snapshot_id=i.snapshot_id WHERE i.cache_key=? AND s.cancelled=FALSE",
                Integer.class, key);
        return count == null ? 0 : count;
    }

    /** 실행권이 일치하는 작업에 결과와 진단을 저장하고 반영됐는지 반환한다. 만료된 소유자의 늦은 결과는 반영되지 않는다. */
    public synchronized boolean ready(Work work, Map<String, String> result, Map<String, Object> diagnostics) {
        return Boolean.TRUE.equals(transaction.execute(status -> {
            int changed = jdbc.update(
                    "UPDATE novel_catalog_translation SET state='READY',result_json=?,error_code=NULL,owner_token=NULL,lease_until=0,diagnostics_json=?,updated_at=? WHERE cache_key=? AND state='RUNNING' AND owner_token=? AND fence=?",
                    json(result), json(diagnostics), System.currentTimeMillis(), work.cacheKey(), work.owner(),
                    work.fence());

            // 실제 승격에 성공한 뒤 새 도착을 같은 트랜잭션에 남긴다. 늦은 결과로 목록 순번을 올리지 않는다.
            if (changed == 1)
                publish(work.cacheKey());
            return changed == 1;
        }));
    }

    /** 현재 실행권 소유자의 실패만 기록한다. 실행권이 바뀐 경우에는 이전 목록 상태를 덮지 않는다. */
    public synchronized void failed(Work work, String code) {
        transaction.executeWithoutResult(status -> {
            int changed = jdbc.update(
                    "UPDATE novel_catalog_translation SET state='FAILED',error_code=?,owner_token=NULL,lease_until=0,updated_at=? WHERE cache_key=? AND state='RUNNING' AND owner_token=? AND fence=?",
                    code, System.currentTimeMillis(), work.cacheKey(), work.owner(), work.fence());
            if (changed == 1)
                publish(work.cacheKey());
        });
    }

    /** 시작 전에 거절된 대기 작업을 실패로 기록한다. 이미 실행 또는 완료된 행은 업데이트 조건에서 제외한다. */
    public synchronized void rejectPending(String key, String code) {
        transaction.executeWithoutResult(status -> {
            if (jdbc.update(
                        "UPDATE novel_catalog_translation SET state='FAILED',error_code=? WHERE cache_key=? AND state='PENDING'",
                        code, key)
                    == 1)
                publish(key);
        });
    }

    /** 소유한 목록의 실패 카드를 명시적으로 다시 대기시킨다. 목록 취소, 요청 키 충돌, 실행 횟수 제한은 오류로 반환한다. */
    public synchronized String retry(long actor, String id, String itemId, String requestKey) {
        Page page = page(actor, id);
        if (page.cancelled())
            throw new NovelProblem("CATALOG_CANCELLED", 409);

        var keys = jdbc.query("SELECT cache_key FROM novel_catalog_item WHERE snapshot_id=? AND item_id=?",
                (row, index) -> row.getString(1), id, itemId);
        if (keys.isEmpty())
            throw new NovelProblem("CATALOG_ITEM_NOT_FOUND", 404);

        String key = keys.getFirst();
        String target = id + ":" + itemId;

        // 먼저 재시도 키와 원래 대상을 대조한다. 동일 요청을 다시 받아도 상태 변경 및 도착 처리를 반복하지 않는다.
        transaction.executeWithoutResult(status -> {
            var prior = jdbc.query("SELECT target_key FROM novel_catalog_retry WHERE actor_id=? AND request_key=?",
                    (row, index) -> row.getString(1), actor, requestKey);
            if (!prior.isEmpty()) {
                if (!prior.getFirst().equals(target))
                    throw new NovelProblem("IDEMPOTENCY_CONFLICT", 409);
                return;
            }

            Integer exhausted = jdbc.queryForObject(
                    "SELECT COUNT(*) FROM novel_catalog_translation WHERE cache_key=? AND state='FAILED' AND attempt_count>=3",
                    Integer.class, key);
            if (exhausted != null && exhausted > 0)
                throw new NovelProblem("CATALOG_RETRY_LIMIT", 409);

            jdbc.update("INSERT INTO novel_catalog_retry(actor_id,request_key,target_key) VALUES(?,?,?)", actor,
                    requestKey, target);
            // READY와 RUNNING은 그대로 반환한다. 실패 카드 하나만 명시 명령으로 재개한다.
            int changed = jdbc.update(
                    "UPDATE novel_catalog_translation SET state='PENDING',error_code=NULL,updated_at=? WHERE cache_key=? AND state='FAILED' AND attempt_count<3",
                    System.currentTimeMillis(), key);
            if (changed == 1)
                publish(key);
        });
        return key;
    }

    /** 사용자 목록의 구독을 취소하고 최종 화면을 반환한다. 다른 목록이 참조하는 작품 번역 상태는 유지한다. */
    public synchronized CatalogModels.Snapshot cancel(long actor, String id) {
        page(actor, id);
        jdbc.update(
                "UPDATE novel_catalog_snapshot SET cancelled=TRUE,event_sequence=event_sequence+1 WHERE snapshot_id=? AND cancelled=FALSE",
                id);
        return snapshot(actor, id);
    }

    /** 소유한 목록에서 도착한 카드와 집계 상태를 함께 읽는다. 중단된 작업을 정리하되 새 번역 호출을 제출하지 않는다. */
    public synchronized CatalogModels.Snapshot snapshot(long actor, String id) {
        page(actor, id);
        // 프로세스 중단으로 끝나지 않은 lease를 실패로 노출한다. GET에서는 새 유료 작업을 제출하지 않는다.
        transaction.executeWithoutResult(status -> {
            var queued = jdbc.query(
                    "SELECT t.cache_key FROM novel_catalog_translation t JOIN novel_catalog_item i ON i.cache_key=t.cache_key WHERE i.snapshot_id=? AND t.state='PENDING' AND t.updated_at<?",
                    (row, index) -> row.getString(1), id, System.currentTimeMillis() - CatalogExecutionBudget.QUEUE_MS);
            for (String key : queued) {
                int changed = jdbc.update(
                        "UPDATE novel_catalog_translation SET state='FAILED',error_code='CATALOG_QUEUE_INTERRUPTED' WHERE cache_key=? AND state='PENDING' AND updated_at<?",
                        key, System.currentTimeMillis() - CatalogExecutionBudget.QUEUE_MS);
                if (changed == 1)
                    publish(key);
            }

            // 미실행 대기와 실행권 만료를 다른 오류로 저장한다. 이미 호출된 작업은 실행권을 올려 지연 응답도 차단한다.
            var abandoned = jdbc.query(
                    "SELECT t.cache_key FROM novel_catalog_translation t JOIN novel_catalog_item i ON i.cache_key=t.cache_key WHERE i.snapshot_id=? AND t.state='RUNNING' AND t.lease_until<?",
                    (row, index) -> row.getString(1), id, System.currentTimeMillis());
            for (String key : abandoned) {
                int changed = jdbc.update(
                        "UPDATE novel_catalog_translation SET state='FAILED',error_code='CATALOG_EXECUTION_INTERRUPTED',owner_token=NULL,fence=fence+1,lease_until=0 WHERE cache_key=? AND state='RUNNING' AND lease_until<?",
                        key, System.currentTimeMillis());
                if (changed == 1)
                    publish(key);
            }
        });

        // 만료 정리가 끝난 후 스냅샷을 다시 읽어 도착 번호와 화면 상태가 같은 시점의 값이 되게 한다.
        return transaction.execute(status -> snapshotInTransaction(actor, id));
    }

    // 목록 잠금 아래 시퀀스와 개별 카드·집계를 읽어 다음 조회가 필요한 이벤트 순서를 정확히 반환한다.
    private CatalogModels.Snapshot snapshotInTransaction(long actor, String id) {
        // 도착 번호와 본문을 같은 snapshot lock 아래 읽어 cursor보다 새로운 본문이 앞서가지 않게 한다.
        jdbc.queryForObject(
                "SELECT snapshot_id FROM novel_catalog_snapshot WHERE snapshot_id=? AND actor_id=? FOR UPDATE",
                String.class, id, actor);
        Page page = page(actor, id);
        List<CatalogModels.Item> items = new ArrayList<>();
        int[] counts = new int[3];
        jdbc.query(
                "SELECT i.*,t.state,t.source_json,t.result_json,t.error_code FROM novel_catalog_item i JOIN novel_catalog_translation t ON t.cache_key=i.cache_key WHERE i.snapshot_id=? ORDER BY CASE WHEN i.arrival_sequence IS NULL THEN 1 ELSE 0 END,i.arrival_sequence,i.source_position",
                row
                -> {
                    counts[0]++;
                    String state = row.getString("state");
                    if (state.equals("READY"))
                        counts[1]++;
                    if (state.equals("FAILED"))
                        counts[2]++;

                    // 모든 카드의 상태를 집계하되 아직 도착 번호가 없는 카드는 화면에서 렌더링하지 않는다.
                    long arrival = row.getLong("arrival_sequence");
                    if (row.wasNull())
                        return;

                    var source = read(row.getString("source_json"), CatalogModels.SourceCard.class);
                    Map<String, String> result = strings(row.getString("result_json"));
                    items.add(new CatalogModels.Item(row.getString("item_id"), source.identifier(),
                            row.getInt("actual_rank"), row.getInt("source_position"), state,
                            text(source.title(), result.get("title"), page.selector().language()),
                            text(source.author(), result.get("author"), page.selector().language()),
                            text(source.synopsis(), result.get("synopsis"), page.selector().language()),
                            text(source.statusText(), result.get("statusText"), page.selector().language()),
                            source.genreText(), source.isShortStory(), arrival, row.getString("error_code"),
                            row.getBoolean("cached")));
                },
                id);
        String state = page.cancelled()              ? "CANCELLED"
                : counts[1] == counts[0]             ? "SUCCEEDED"
                : counts[1] + counts[2] == counts[0] ? "PARTIAL"
                                                     : "RUNNING";
        return new CatalogModels.Snapshot(id, page.sequence(), state, counts[0], counts[1], counts[2],
                page.source().pageInfo(), page.selector(), List.copyOf(items), page.traceId(),
                page.source().sourceFetchMs());
    }

    // 지정 사용자의 저장 목록과 원문을 읽는다. 번호가 다른 사용자의 것이어도 동일한 미발견 오류를 낸다.
    private Page page(long actor, String id) {
        var pages = jdbc.query("SELECT * FROM novel_catalog_snapshot WHERE snapshot_id=? AND actor_id=?",
                (row, index)
                        -> new Page(id, actor, read(row.getString("selector_json"), CatalogModels.Selector.class),
                                read(row.getString("source_json"), CatalogModels.SourcePage.class),
                                row.getBoolean("cancelled"), row.getLong("event_sequence"), row.getString("trace_id"),
                                row.getString("selector_hash")),
                id, actor);
        if (pages.isEmpty())
            throw new NovelProblem("CATALOG_NOT_FOUND", 404);
        return pages.getFirst();
    }

    // 번역을 참조하는 각 목록의 변경 시퀀스를 갱신하도록 현재 트랜잭션에서 알린다.
    private void publish(String key) {
        var snapshots = jdbc.query(
                "SELECT snapshot_id FROM novel_catalog_item WHERE cache_key=?", (row, index) -> row.getString(1), key);
        for (String id : snapshots)
            publishToSnapshot(id, key);
    }

    // 목록마다 새 이벤트 번호를 할당한다. 완료 상태에서 아직 도착 번호가 없는 연결만 해당 번호를 확정한다.
    private void publishToSnapshot(String id, String key) {
        // row update가 snapshot의 도착 번호 할당을 직렬화한다. retry는 기존 번호를 유지한다.
        jdbc.update("UPDATE novel_catalog_snapshot SET event_sequence=event_sequence+1 WHERE snapshot_id=?", id);
        Long next = jdbc.queryForObject(
                "SELECT event_sequence FROM novel_catalog_snapshot WHERE snapshot_id=?", Long.class, id);
        String state =
                jdbc.queryForObject("SELECT state FROM novel_catalog_translation WHERE cache_key=?", String.class, key);
        if (List.of("READY", "FAILED").contains(state)) {
            jdbc.update(
                    "UPDATE novel_catalog_item SET arrival_sequence=COALESCE(arrival_sequence,?) WHERE snapshot_id=? AND cache_key=?",
                    next, id, key);
        }
    }

    // 원문 표시는 유지하고 기존 한국어 응답에만 번역 필드를 채운다.
    private CatalogModels.Text text(String raw, String translated, String language) {
        return new CatalogModels.Text(raw, raw, language.equals("ko") ? translated : null);
    }

    // 저장 형식으로 직렬화하고 실패하면 현재 쓰기 트랜잭션에서 오류로 처리한다.
    private String json(Object value) {
        try {
            return mapper.writeValueAsString(value);
        } catch (Exception failure) {
            throw new IllegalStateException("Catalog serialization failed", failure);
        }
    }
    private <T> T read(String value, Class<T> type) {
        try {
            return mapper.readValue(value, type);
        } catch (Exception failure) {
            throw new IllegalStateException("Catalog stored value invalid", failure);
        }
    }
    // 저장된 번역과 용어 JSON을 문자열 맵으로 읽는다. 저장 형식이 깨졌으면 상태 오류를 낸다.
    private Map<String, String> strings(String value) {
        try {
            return mapper.readValue(value, STRINGS);
        } catch (Exception failure) {
            throw new IllegalStateException("Catalog stored translation invalid", failure);
        }
    }
}
