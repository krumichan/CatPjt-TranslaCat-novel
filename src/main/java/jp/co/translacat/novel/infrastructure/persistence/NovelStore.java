package jp.co.translacat.novel.infrastructure.persistence;

import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.application.NovelRepository;
import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.domain.SentenceSegmenter;
import jp.co.translacat.novel.domain.TranslationPolicy;
import org.springframework.dao.DuplicateKeyException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;

@Repository
public class NovelStore implements NovelRepository {
    private final JdbcTemplate jdbc;
    private final TransactionTemplate transactions;
    private final ObjectMapper json;

    public NovelStore(
            JdbcTemplate jdbc, org.springframework.transaction.PlatformTransactionManager manager, ObjectMapper json) {
        this.jdbc = jdbc;
        this.transactions = new TransactionTemplate(manager);
        this.json = json;
    }

    /** 회차의 현재 원문과 수집 시각을 반환한다. 현재 원문을 가리키는 행이 없으면 빈 값이다. */
    public Optional<StoredSource> current(EpisodeKey key) {
        return jdbc
                .query("SELECT COALESCE(c.source_json,r.source_json),c.fetched_at FROM novel_source_current c "
                                + "JOIN novel_source_revision r ON r.source_key=c.source_key AND r.revision=c.revision "
                                + "WHERE c.source_key=?",
                        (rs, row)
                                -> new StoredSource(read(rs.getString(1), SourceEpisode.class), rs.getLong(2)),
                        key.value())
                .stream()
                .findFirst();
    }

    /** 회차의 지정 원문 리비전을 읽는다. 이전 리비전도 읽을 수 있으며 존재하지 않으면 미발견 오류를 낸다. */
    public SourceEpisode revision(EpisodeKey key, String revision) {
        List<SourceEpisode> found =
                jdbc.query("SELECT source_json FROM novel_source_revision WHERE source_key=? AND revision=?",
                        (rs, row) -> read(rs.getString(1), SourceEpisode.class), key.value(), revision);
        if (found.isEmpty()) {
            throw new NovelProblem("SOURCE_REVISION_NOT_FOUND", 404);
        }
        return found.getFirst();
    }

    /** 불변 원문을 보존하고 수집 시각이 더 최신인 결과만 현재 원문에 반영한다. 실제로 저장된 현재 원문을 반환한다. */
    public SourceEpisode saveSource(EpisodeKey key, SourceEpisode source, long fetchedAt) {
        // immutable revision을 먼저 저장한다. 기존 원문/번역 행은 삭제하지 않는다.
        try {
            jdbc.update("INSERT INTO novel_source_revision(source_key,revision,source_json,fetched_at) VALUES(?,?,?,?)",
                    key.value(), source.revision(), write(source), fetchedAt);
        } catch (DuplicateKeyException ignored) {
            // 같은 revision 재조회는 원래 snapshot을 보존한다.
        }
        // 리비전 행을 저장한 후 최신 포인터를 바꾼다. 목록이 아직 저장되지 않은 리비전을 가리키지 않게 한다.
        try {
            jdbc.update("INSERT INTO novel_source_current(source_key,revision,fetched_at,source_json) VALUES(?,?,?,?)",
                    key.value(), source.revision(), fetchedAt, write(source));
        } catch (DuplicateKeyException ignored) {
            // 먼저 시작한 느린 수집 결과가 나중 snapshot을 덮어쓰지 않는다.
            jdbc.update(
                    "UPDATE novel_source_current SET revision=?,fetched_at=?,source_json=? WHERE source_key=? AND fetched_at<?",
                    source.revision(), fetchedAt, write(source), key.value(), fetchedAt);
        }
        return current(key).orElseThrow().source();
    }

    /** 사용자 요청 키를 정규 캐시 키에 묶고 작업을 생성하거나 재사용한다. 키 형식 오류와 다른 입력으로의 재사용을 거부한다. */
    public Job create(EpisodeKey key, SourceEpisode source, long actorId, String cacheKey, String requestKey) {
        if (requestKey == null || !requestKey.matches("[A-Za-z0-9._:-]{1,100}")) {
            throw new NovelProblem("IDEMPOTENCY_KEY_INVALID", 400);
        }
        // 사용자+멱등 키는 DB unique constraint로 경쟁 요청에서도 한 cache identity에만 묶인다.
        try {
            jdbc.update("INSERT INTO novel_idempotency(actor_id,request_key,cache_key) VALUES(?,?,?)", actorId,
                    requestKey, cacheKey);
        } catch (DuplicateKeyException ignored) {
            String previous =
                    jdbc.queryForObject("SELECT cache_key FROM novel_idempotency WHERE actor_id=? AND request_key=?",
                            String.class, actorId, requestKey);
            if (!cacheKey.equals(previous)) {
                throw new NovelProblem("IDEMPOTENCY_CONFLICT", 409);
            }
        }

        // 같은 사용자 요청의 캐시 키를 확인한 뒤 작업을 등록한다. 서로 다른 요청 키라도 캐시 키가 같으면 같은 작업을 읽는다.
        try {
            jdbc.update("INSERT INTO novel_translation_job(cache_key,job_id,source_key,revision,actor_id,state,"
                            + "result_json,errors_json,owner_token,fence,lease_until,event_sequence,provider_calls,input_tokens,output_tokens,updated_at) "
                            + "VALUES(?,?,?,?,?,'QUEUED','{}','{}',NULL,0,0,0,0,0,0,?)",
                    cacheKey, UUID.randomUUID().toString(), key.value(), source.revision(), actorId,
                    System.currentTimeMillis());
        } catch (DuplicateKeyException ignored) {
            // 원문+정책+actor cache unique는 서로 다른 멱등 키도 동일 작업으로 합친다.
        }
        return byCache(cacheKey).orElseThrow();
    }

    /** 저장된 캐시 키의 작업을 반환한다. 호출자는 먼저 현재 사용자와 번역 정책에 속한 키를 선택한다. */
    public Optional<Job> byCache(String cacheKey) {
        return jdbc.query("SELECT * FROM novel_translation_job WHERE cache_key=?", mapper(), cacheKey)
                .stream()
                .findFirst();
    }

    /** 사용자와 회차에 속한 작업을 번호로 조회한다. 다른 범위의 번호도 작업 미발견으로 응답한다. */
    public Job byId(EpisodeKey key, String id, long actorId) {
        List<Job> jobs =
                jdbc.query("SELECT * FROM novel_translation_job WHERE job_id=? AND source_key=? AND actor_id=?",
                        mapper(), id, key.value(), actorId);
        if (jobs.isEmpty()) {
            throw new NovelProblem("JOB_NOT_FOUND", 404);
        }
        return jobs.getFirst();
    }

    /** 대기·만료 또는 명시적으로 다시 요청한 작업의 실행권을 얻는다. 호출 예산이나 인계 조건에 막히면 빈 값을 반환한다. */
    public Optional<Job> claim(String cacheKey, boolean retry, long leaseMillis) {
        long now = System.currentTimeMillis();
        String owner = UUID.randomUUID().toString();
        // 모든 인스턴스가 같은 DB predicate로 lease를 얻는다. 외부 호출 중 DB lock은 없다.
        // 인계된 회차는 취소 뒤에도 명시 복구로만 재개한다. 원래 A가 다시 생성할 수 없다.
        int changed = jdbc.update("UPDATE novel_translation_job SET state='RUNNING',owner_token=?,fence=fence+1,"
                        + "lease_until=?,event_sequence=event_sequence+1,updated_at=? WHERE cache_key=? AND "
                        + "(state='QUEUED' OR (state='RUNNING' AND lease_until<?) OR (?=TRUE AND state IN ('FAILED','PARTIAL','CANCELLED'))) "
                        + "AND provider_calls<256 AND NOT EXISTS(SELECT 1 FROM novel_repair_target r "
                        + "WHERE r.cache_key=novel_translation_job.cache_key)",
                owner, now + leaseMillis, now, cacheKey, now, retry);
        return changed == 1 ? byCache(cacheKey) : Optional.empty();
    }

    /** 현재 원문과 아직 유효한 실행권을 확인해 호출 예산 한 건을 소모한다. 조건이 바뀌면 false를 반환한다. */
    public boolean reserveCall(Job job) {
        return jdbc.update("UPDATE novel_translation_job SET provider_calls=provider_calls+1 WHERE cache_key=? "
                               + "AND owner_token=? AND fence=? AND state='RUNNING' AND lease_until>? AND provider_calls<256 "
                               + "AND EXISTS(SELECT 1 FROM novel_source_current s WHERE s.source_key=novel_translation_job.source_key "
                               + "AND s.revision=novel_translation_job.revision)",
                       job.cacheKey(), job.owner(), job.fence(), System.currentTimeMillis())
                == 1;
    }

    /** 소유한 작업에 결과·오류·사용량을 함께 기록한다. 만료, 소유권 변경 또는 원문 변경은 병합을 거부한다. */
    public boolean merge(
            Job owner, Map<String, String> results, Map<String, String> errors, long inputTokens, long outputTokens) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            Job current = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), owner.cacheKey());
            if (!owns(current, owner) || current.leaseUntil() <= System.currentTimeMillis()) {
                return false;
            }

            // 잠금으로 소유권을 확인한 후 현재 원문을 읽는다. 원문이 바뀌었으면 새 결과를 쓰기 전에 기존 작업을 취소한다.
            List<String> revisions = jdbc.queryForList(
                    "SELECT revision FROM novel_source_current WHERE source_key=?", String.class, owner.sourceKey());
            if (revisions.isEmpty() || !owner.revision().equals(revisions.getFirst())) {
                jdbc.update(
                        "UPDATE novel_translation_job SET state='CANCELLED',event_sequence=event_sequence+1 WHERE cache_key=?",
                        owner.cacheKey());
                return false;
            }

            // 청크 전체를 검증한 후 한 짧은 transaction에서 결과와 오류를 함께 반영한다.
            Map<String, String> merged = new HashMap<>(current.results());
            Map<String, String> failed = new HashMap<>(current.errors());
            if (!errors.isEmpty())
                recordInitialErrors(current, errors);
            // 복구 대상으로 인계된 ID와 이미 확정된 정상 값은 원래 A의 늦은 응답이 덮지 못한다.
            var handedOff = jdbc.queryForList(
                    "SELECT segment_id FROM novel_repair_target WHERE cache_key=?", String.class, owner.cacheKey());
            results.forEach((id, value) -> {
                if (!handedOff.contains(id))
                    merged.putIfAbsent(id, value);
            });
            merged.keySet().forEach(failed::remove);
            errors.forEach((id, code) -> {
                if (!merged.containsKey(id)) {
                    failed.put(id, code);
                }
            });
            jdbc.update("UPDATE novel_translation_job SET result_json=?,errors_json=?,event_sequence=event_sequence+1,"
                            + "input_tokens=input_tokens+?,output_tokens=output_tokens+?,updated_at=? WHERE cache_key=?",
                    write(merged), write(failed), inputTokens, outputTokens, System.currentTimeMillis(),
                    owner.cacheKey());
            return true;
        }));
    }

    public void finish(Job owner, SourceEpisode source) {
        finish(owner, source, true);
    }

    @Override
    /** 현재 소유자의 초기 작업을 종료한다. 외부 응답 전체 검증과 별도 복구 상태를 반영해 최종 화면 상태를 정한다. */
    public void finish(Job owner, SourceEpisode source, boolean providerVerified) {
        transactions.executeWithoutResult(status -> {
            Job current = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), owner.cacheKey());
            if (!owns(current, owner)) {
                return;
            }

            // 빈 원문은 대상 수에서 빼고 초기 실행이 실제 받은 결과와 전체 검증 여부를 따로 기록한다.
            long target = source.segments()
                                  .stream()
                                  .filter(s -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa()))
                                  .count();
            String initial = providerVerified && current.results().size() == target ? "SUCCEEDED"
                    : current.results().isEmpty()                                   ? "FAILED"
                                                                                    : "PARTIAL";
            Map<String, String> errors = new HashMap<>(current.errors());
            source.segments()
                    .stream()
                    .filter(s
                            -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa())
                                    && !current.results().containsKey(s.id()))
                    .forEach(s -> errors.putIfAbsent(s.id(), "PROGRESSIVE_TAIL_INCOMPLETE"));
            // 초기 실행의 실패 이력은 복구 후에도 변경하지 않는다.
            try {
                jdbc.update(
                        "INSERT INTO novel_initial_attempt(cache_key,state,errors_json,completed_at) VALUES(?,?,?,?)",
                        owner.cacheKey(), initial, write(errors), System.currentTimeMillis());
            } catch (DuplicateKeyException ignored) {
                recordInitialErrors(current, errors);
                jdbc.update(
                        "UPDATE novel_initial_attempt SET state=?,completed_at=? WHERE cache_key=? AND completed_at=0",
                        initial, System.currentTimeMillis(), current.cacheKey());
            }

            // 초기 실행 이력을 고정한 뒤 복구 상태를 합친다. 복구 작업이 실행 중이면 전체 화면은 계속 진행 중이다.
            boolean recovered =
                    jdbc.queryForObject("SELECT COUNT(*) FROM novel_repair WHERE cache_key=? AND state='SUCCEEDED'",
                            Integer.class, owner.cacheKey())
                    > 0;
            boolean repairing =
                    jdbc.queryForObject("SELECT COUNT(*) FROM novel_repair WHERE cache_key=? AND state='RUNNING'",
                            Integer.class, owner.cacheKey())
                    > 0;
            String state = repairing                                                        ? "RUNNING"
                    : (providerVerified || recovered) && current.results().size() == target ? "SUCCEEDED"
                                                                                            : initial;
            jdbc.update(
                    "UPDATE novel_translation_job SET state=?,lease_until=0,event_sequence=event_sequence+1,updated_at=? WHERE cache_key=?",
                    state, System.currentTimeMillis(), owner.cacheKey());
            jdbc.update("UPDATE novel_translation_job SET errors_json=? WHERE cache_key=?", write(errors),
                    owner.cacheKey());
        });
    }

    /** 큐 제출이 거절됐을 때 소유자와 실행 세대가 일치하는 작업을 대기 상태로 돌려놓는다. */
    public void releaseRejected(Job owner) {
        jdbc.update(
                "UPDATE novel_translation_job SET state='QUEUED',lease_until=0,owner_token=NULL WHERE cache_key=? AND owner_token=? AND fence=?",
                owner.cacheKey(), owner.owner(), owner.fence());
    }

    /** 중단된 복구와 초기 작업의 실행권을 정리하고 현재 결과를 반환한다. 이미 저장한 번역은 보존한다. */
    public Job expireAbandoned(Job job, SourceEpisode source) {
        expireRepairs(job, source);
        if (job.leaseUntil() == 0
                && jdbc.queryForObject(
                           "SELECT COUNT(*) FROM novel_initial_attempt WHERE cache_key=? AND completed_at>0",
                           Integer.class, job.cacheKey())
                        > 0)
            return byCache(job.cacheKey()).orElseThrow();
        if (!"RUNNING".equals(job.state()) || job.leaseUntil() >= System.currentTimeMillis()) {
            return job;
        }

        // 읽은 뒤 다른 워커가 상태를 바꿀 수 있으므로 잠금 안에서 기한 조건을 다시 평가한다.
        return transactions.execute(status -> {
            Job current = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), job.cacheKey());
            if (!"RUNNING".equals(current.state()) || current.leaseUntil() >= System.currentTimeMillis()) {
                return current;
            }
            // 프로세스 유실 후 status 조회도 명시적으로 실패를 확정한다. 오래된 owner는 fencing으로 무효화한다.
            Map<String, String> errors = new HashMap<>(current.errors());
            source.segments()
                    .stream()
                    .filter(segment
                            -> !jp.co.translacat.novel.domain.SourceText.isBlank(segment.plainJa())
                                    && !current.results().containsKey(segment.id()))
                    .forEach(segment -> errors.putIfAbsent(segment.id(), "JOB_LEASE_EXPIRED"));
            String state = current.results().isEmpty() ? "FAILED" : "PARTIAL";
            recordInitialErrors(current, errors);
            jdbc.update("UPDATE novel_initial_attempt SET state=?,completed_at=? WHERE cache_key=? AND completed_at=0",
                    state, System.currentTimeMillis(), job.cacheKey());
            jdbc.update("UPDATE novel_translation_job SET state=?,errors_json=?,fence=fence+1,owner_token=NULL,"
                            + "event_sequence=event_sequence+1 WHERE cache_key=?",
                    state, write(errors), job.cacheKey());
            return byCache(job.cacheKey()).orElseThrow();
        });
    }

    /** 같은 작품의 사용자 용어집과 버전을 읽는다. 저장값이 없으면 기본 버전의 빈 용어집을 반환한다. */
    public Glossary glossary(EpisodeKey key, long actorId) {
        return jdbc
                .query("SELECT glossary_version,terms_json FROM novel_glossary WHERE work_key=? AND actor_id=?",
                        (rs, row) -> new Glossary(rs.getString(1), map(rs.getString(2))), workKey(key), actorId)
                .stream()
                .findFirst()
                .orElse(new Glossary(TranslationPolicy.GLOSSARY_VERSION, Map.of()));
    }

    /** 사용자 용어집의 검증과 버전 확인 후 값을 저장한다. 입력 한도, 예상 버전 또는 동시 등록 충돌이 발생하면 저장하지 않는다. */
    public Glossary saveGlossary(EpisodeKey key, long actorId, String expectedVersion, Map<String, String> terms) {
        if (terms == null || terms.size() > 100
                || terms.entrySet().stream().anyMatch(entry
                        -> entry.getKey() == null || entry.getValue() == null || entry.getKey().isBlank()
                                || entry.getValue().isBlank() || entry.getKey().length() > 128
                                || entry.getValue().length() > 128)
                || terms.entrySet()
                                .stream()
                                .mapToInt(entry -> entry.getKey().length() + entry.getValue().length())
                                .sum()
                        > 4000) {
            throw new NovelProblem("GLOSSARY_INVALID", 422);
        }

        // 내용이 같으면 입력 순서가 달라도 같은 버전을 얻도록 키를 정렬한 뒤 JSON을 만들고 전송 크기를 확인한다.
        String encoded = write(new java.util.TreeMap<>(terms));
        if (encoded.getBytes(java.nio.charset.StandardCharsets.UTF_8).length > 6000) {
            throw new NovelProblem("GLOSSARY_TOO_LARGE", 413);
        }

        String version = terms.isEmpty() ? TranslationPolicy.GLOSSARY_VERSION
                                         : SentenceSegmenter.hash("glossary-context-v1:" + encoded);
        // 저장할 값이 확정된 뒤 행을 잠가 예상 버전을 대조한다. 새 행 경쟁도 같은 버전 충돌로 처리한다.
        return transactions.execute(status -> {
            List<Glossary> found = jdbc.query("SELECT glossary_version,terms_json FROM novel_glossary "
                            + "WHERE work_key=? AND actor_id=? FOR UPDATE",
                    (rs, row) -> new Glossary(rs.getString(1), map(rs.getString(2))), workKey(key), actorId);
            String current = found.isEmpty() ? TranslationPolicy.GLOSSARY_VERSION : found.getFirst().version();
            if (!current.equals(expectedVersion)) {
                throw new NovelProblem("GLOSSARY_VERSION_CHANGED", 409);
            }
            if (found.isEmpty()) {
                try {
                    jdbc.update(
                            "INSERT INTO novel_glossary(work_key,actor_id,glossary_version,terms_json) VALUES(?,?,?,?)",
                            workKey(key), actorId, version, encoded);
                } catch (DuplicateKeyException conflict) {
                    throw new NovelProblem("GLOSSARY_VERSION_CHANGED", 409);
                }
            } else {
                jdbc.update("UPDATE novel_glossary SET glossary_version=?,terms_json=? WHERE work_key=? AND actor_id=?",
                        version, encoded, workKey(key), actorId);
            }
            return new Glossary(version, Map.copyOf(terms));
        });
    }

    private String workKey(EpisodeKey key) {
        return key.platform() + ":" + key.novel();
    }

    /** 조회 대상 작업의 저장 진단을 읽는다. 저장 JSON을 해석할 수 없으면 데이터 오류가 발생한다. */
    public Map<String, Object> diagnostics(Job job) {
        String encoded = jdbc.queryForObject(
                "SELECT diagnostics_json FROM novel_translation_job WHERE cache_key=?", String.class, job.cacheKey());
        try {
            return json.readValue(encoded, new TypeReference<>() {});
        } catch (Exception exception) {
            throw new NovelProblem("PERSISTED_DATA_INVALID", 500);
        }
    }

    /** 같은 소유자 토큰과 실행 세대의 진단을 기록한다. 갱신 성공 여부를 반환한다. */
    public boolean saveDiagnostics(Job owner, Map<String, Object> diagnostics) {
        // 동일 owner의 계측 snapshot만 저장한다. 재시작 전 늦은 스레드는 새 실행 계측을 덮지 못한다.
        return jdbc.update(
                       "UPDATE novel_translation_job SET diagnostics_json=? WHERE cache_key=? AND owner_token=? AND fence=?",
                       write(diagnostics), owner.cacheKey(), owner.owner(), owner.fence())
                == 1;
    }

    /** 사용자의 회차 작업 취소를 확정한다. 대기 또는 실행 중일 때만 실행권을 무효화하고 기존 번역은 보존한다. */
    public Job cancel(EpisodeKey key, String jobId, long actorId, SourceEpisode source) {
        return transactions.execute(status -> {
            List<Job> found = jdbc.query(
                    "SELECT * FROM novel_translation_job WHERE job_id=? AND source_key=? AND actor_id=? FOR UPDATE",
                    mapper(), jobId, key.value(), actorId);
            if (found.isEmpty())
                throw new NovelProblem("JOB_NOT_FOUND", 404);

            Job current = found.getFirst();
            if (!List.of("QUEUED", "RUNNING").contains(current.state()))
                return current;

            // 작업 행을 잠근 상태에서 복구 소유권도 먼저 회수한다. 전송 중인 복구의 늦은 응답이 끼어들지 않게 한다.
            jdbc.update(
                    "UPDATE novel_repair SET state='CANCELLED',owner_token=NULL,fence=fence+1,lease_until=0 WHERE cache_key=? AND state='RUNNING'",
                    current.cacheKey());
            // 문장이 모두 보였더라도 provider 최종 검증·저장 확정 전에는 성공이 아니다.
            Map<String, String> errors = new HashMap<>(current.errors());
            source.segments()
                    .stream()
                    .filter(s
                            -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa())
                                    && !current.results().containsKey(s.id()))
                    .forEach(s -> errors.putIfAbsent(s.id(), "JOB_CANCELLED"));
            recordInitialErrors(current, errors);
            jdbc.update(
                    "UPDATE novel_initial_attempt SET state='CANCELLED',completed_at=? WHERE cache_key=? AND completed_at=0",
                    System.currentTimeMillis(), current.cacheKey());
            jdbc.update(
                    "UPDATE novel_translation_job SET state='CANCELLED',errors_json=?,owner_token=NULL,fence=fence+1,"
                            + "lease_until=0,event_sequence=event_sequence+1,updated_at=? WHERE cache_key=?",
                    write(errors), System.currentTimeMillis(), current.cacheKey());
            return byCache(current.cacheKey()).orElseThrow();
        });
    }

    /** 실패 구간의 복구권을 획득하거나 이미 등록된 복구를 반환한다. 완료·미확정·제공자 거절 구간의 계약을 각각 적용한다. */
    public RepairClaim claimRepair(Job job, SourceEpisode source, List<String> requested, String requestKey,
            String traceId, long leaseMillis) {
        if (requestKey == null || !requestKey.matches("[A-Za-z0-9._:-]{1,100}"))
            throw new NovelProblem("IDEMPOTENCY_KEY_INVALID", 400);
        return transactions.execute(status -> {
            Job current = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), job.cacheKey());
            if (!sourceCurrent(current))
                throw new NovelProblem("SOURCE_REVISION_CHANGED", 409);

            // 새 복구권을 만들기 전에 같은 사용자의 요청 키를 확인한다. 다른 캐시에 붙은 키는 재사용을 거부한다.
            var previous = jdbc.query("SELECT * FROM novel_repair WHERE actor_id=? AND request_key=?", repairMapper(),
                    current.actorId(), requestKey);
            if (!previous.isEmpty()) {
                if (!previous.getFirst().cacheKey().equals(current.cacheKey()))
                    throw new NovelProblem("IDEMPOTENCY_CONFLICT", 409);
                return new RepairClaim(previous.getFirst(), false);
            }
            // 한 회차 안에서는 한 복구 작업만 활성화한다. 원래 A lease와는 독립적이다.
            var active =
                    jdbc.query("SELECT * FROM novel_repair WHERE cache_key=? AND state='RUNNING' AND lease_until>?",
                            repairMapper(), current.cacheKey(), System.currentTimeMillis());
            if (!active.isEmpty())
                return new RepairClaim(active.getFirst(), false);

            // 유효한 원문 구간에서 실패가 확정된 대상만 모은다. 아직 결과를 기다리는 구간을 원래 작업에서 가져오지 않는다.
            var valid = source.segments()
                                .stream()
                                .filter(s -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa()))
                                .map(SourceEpisode.Segment::id)
                                .toList();
            var targets = new java.util.ArrayList<String>();
            for (String id : requested) {
                if (!valid.contains(id))
                    throw new NovelProblem("SEGMENT_NOT_FOUND", 404);
                if (current.results().containsKey(id))
                    continue;
                if (!current.errors().containsKey(id))
                    throw new NovelProblem("SEGMENT_STILL_PENDING", 409);
                if (current.errors().get(id).contains("REFUS"))
                    throw new NovelProblem("PROVIDER_REFUSAL", 422);
                if (!targets.contains(id))
                    targets.add(id);
            }
            if (targets.isEmpty())
                return new RepairClaim(null, false);

            // 복구 대상을 원문 순서로 고정한 뒤 대상별 소유자를 연결한다. 원래 작업의 지연 결과는 이 소유 정보를 확인한다.
            targets.sort(java.util.Comparator.comparingInt(valid::indexOf));
            String id = UUID.randomUUID().toString(), token = UUID.randomUUID().toString();
            long now = System.currentTimeMillis();
            jdbc.update(
                    "INSERT INTO novel_repair(repair_id,cache_key,actor_id,request_key,state,targets_json,results_json,errors_json,owner_token,fence,lease_until,trace_id,created_at) VALUES(?,?,?,?,'RUNNING',?,'{}','{}',?,1,?,?,?)",
                    id, current.cacheKey(), current.actorId(), requestKey, write(targets), token, now + leaseMillis,
                    traceId, now);
            for (String target : targets) {
                int changed =
                        jdbc.update("UPDATE novel_repair_target SET repair_id=? WHERE cache_key=? AND segment_id=?", id,
                                current.cacheKey(), target);
                if (changed == 0)
                    jdbc.update("INSERT INTO novel_repair_target(cache_key,segment_id,repair_id) VALUES(?,?,?)",
                            current.cacheKey(), target, id);
            }
            jdbc.update(
                    "UPDATE novel_translation_job SET state='RUNNING',event_sequence=event_sequence+1 WHERE cache_key=?",
                    current.cacheKey());
            return new RepairClaim(repairById(id), true);
        });
    }

    /** 지정 작업의 가장 최근 복구를 반환한다. 같은 시각에는 복구 ID 순서로 비교한다. */
    public Optional<Repair> latestRepair(Job job) {
        return jdbc
                .query("SELECT * FROM novel_repair WHERE cache_key=? ORDER BY created_at DESC,repair_id DESC",
                        repairMapper(), job.cacheKey())
                .stream()
                .findFirst();
    }

    /** 복구 집계와 별도로 초기 실행 상태를 읽는다. 옛 행에 초기 기록이 없으면 현재 실행권과 상태를 사용한다. */
    public String initialAttemptState(Job job) {
        return jdbc
                .queryForList("SELECT state FROM novel_initial_attempt WHERE cache_key=?", String.class, job.cacheKey())
                .stream()
                .findFirst()
                .orElse(job.leaseUntil() > System.currentTimeMillis() ? "RUNNING" : job.state());
    }

    /** 지정 복구의 진단을 읽는다. 저장된 진단이 없으면 빈 맵이며, 내용이 손상된 경우 데이터 오류가 발생한다. */
    public Map<String, Object> repairDiagnostics(Repair repair) {
        return jdbc
                .query("SELECT diagnostics_json FROM novel_repair_diagnostics WHERE repair_id=?",
                        (rs, row)
                                -> {
                            try {
                                return json.<Map<String, Object>>readValue(rs.getString(1), new TypeReference<>() {});
                            } catch (Exception invalid) {
                                throw new NovelProblem("PERSISTED_DATA_INVALID", 500);
                            }
                        },
                        repair.id())
                .stream()
                .findFirst()
                .orElse(Map.of());
    }
    /** 같은 복구 소유자와 실행 세대의 진단만 저장한다. 취소 또는 새 실행으로 소유권이 바뀌면 그대로 돌아간다. */
    public void saveRepairDiagnostics(Repair owner, Map<String, Object> diagnostics) {
        transactions.executeWithoutResult(status -> {
            Repair current = jdbc.queryForObject(
                    "SELECT * FROM novel_repair WHERE repair_id=? FOR UPDATE", repairMapper(), owner.id());
            if (current.fence() != owner.fence() || !java.util.Objects.equals(current.owner(), owner.owner()))
                return;

            // 실행권을 확인한 뒤에만 갱신하거나 최초 진단 행을 삽입한다.
            String encoded = write(diagnostics);
            int changed = jdbc.update(
                    "UPDATE novel_repair_diagnostics SET diagnostics_json=? WHERE repair_id=?", encoded, owner.id());
            if (changed == 0)
                jdbc.update("INSERT INTO novel_repair_diagnostics(repair_id,diagnostics_json) VALUES(?,?)", owner.id(),
                        encoded);
        });
    }

    /** 복구에 유효한 권한·원문·전체 호출 예산이 있는지 확인하고, 원래 작업과 공유하는 호출 수를 한 건 늘린다. */
    public boolean reserveRepairCall(Repair owner) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            Job job = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), owner.cacheKey());
            if (!repairOwns(repairById(owner.id()), owner)
                    || !sourceCurrent(job)
                    || job.state().equals("CANCELLED")
                    || job.providerCalls() >= 256)
                return false;

            jdbc.update("UPDATE novel_translation_job SET provider_calls=provider_calls+1 WHERE cache_key=?",
                    owner.cacheKey());
            return true;
        }));
    }

    /** 현재 복구가 맡은 구간의 결과·오류를 저장하고 반영 여부를 반환한다. 요청 범위 밖의 구간은 오류로 거부한다. */
    public boolean mergeRepair(
            Repair owner, Map<String, String> values, Map<String, String> errors, long input, long output) {
        return Boolean.TRUE.equals(transactions.execute(status -> {
            Job job = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), owner.cacheKey());
            Repair current = repairById(owner.id());
            if (!repairOwns(current, owner) || !sourceCurrent(job) || job.state().equals("CANCELLED"))
                return false;
            if (!current.targetIds().containsAll(values.keySet()) || !current.targetIds().containsAll(errors.keySet()))
                throw new NovelProblem("REPAIR_TARGET_MISMATCH", 500);

            // 전체 작업과 복구 단위의 상태를 각각 계산한다. 아직 이 복구에 속하는 구간만 받아 기존 성공을 덮지 않는다.
            var merged = new HashMap<>(job.results());
            var failed = new HashMap<>(job.errors());
            var accepted = new HashMap<>(current.results());
            var rejected = new HashMap<>(current.errors());
            for (var entry : values.entrySet()) {
                String targetOwner = jdbc.queryForObject(
                        "SELECT repair_id FROM novel_repair_target WHERE cache_key=? AND segment_id=?", String.class,
                        owner.cacheKey(), entry.getKey());
                if (!owner.id().equals(targetOwner))
                    return false;

                merged.putIfAbsent(entry.getKey(), entry.getValue());
                accepted.put(entry.getKey(), merged.get(entry.getKey()));
                failed.remove(entry.getKey());
                rejected.remove(entry.getKey());
            }
            errors.forEach((id, code) -> {
                if (!merged.containsKey(id)) {
                    failed.put(id, code);
                    rejected.put(id, code);
                }
            });
            jdbc.update(
                    "UPDATE novel_translation_job SET result_json=?,errors_json=?,input_tokens=input_tokens+?,output_tokens=output_tokens+?,event_sequence=event_sequence+1 WHERE cache_key=?",
                    write(merged), write(failed), input, output, owner.cacheKey());
            // 전체 작업과 복구 결과를 같은 잠금과 트랜잭션에서 내보내 이후 조회가 절반만 읽지 않게 한다.
            jdbc.update("UPDATE novel_repair SET results_json=?,errors_json=? WHERE repair_id=?", write(accepted),
                    write(rejected), owner.id());
            return true;
        }));
    }

    /** 실행권이 유효한 복구의 대상별 저장 결과로 종료 상태를 정하고 전체 회차 상태를 갱신한다. */
    public void finishRepair(Repair owner, SourceEpisode source) {
        transactions.executeWithoutResult(status -> {
            Job job = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), owner.cacheKey());
            Repair current = repairById(owner.id());
            if (!repairOwns(current, owner))
                return;

            // 대상별 저장이 모두 끝났는지로 복구를 먼저 확정한 후 초기 실행과 합친 회차 상태를 계산한다.
            String state = current.results().size() == current.targetIds().size() ? "SUCCEEDED"
                    : current.results().isEmpty()                                 ? "FAILED"
                                                                                  : "PARTIAL";
            jdbc.update("UPDATE novel_repair SET state=?,lease_until=0 WHERE repair_id=?", state, owner.id());
            refreshAggregate(job, source);
        });
    }

    // 종료되지 않은 만료 복구의 기존 소유권을 무효화한다. 상태가 실제로 바뀐 경우에만 전체 회차를 다시 집계한다.
    private void expireRepairs(Job job, SourceEpisode source) {
        transactions.executeWithoutResult(status -> {
            Job current = jdbc.queryForObject(
                    "SELECT * FROM novel_translation_job WHERE cache_key=? FOR UPDATE", mapper(), job.cacheKey());
            int count = jdbc.update(
                    "UPDATE novel_repair SET state='FAILED',owner_token=NULL,fence=fence+1,lease_until=0 WHERE cache_key=? AND state='RUNNING' AND lease_until<?",
                    job.cacheKey(), System.currentTimeMillis());
            if (count > 0)
                refreshAggregate(current, source);
        });
    }

    // 작업 행을 잠근 호출자에게서 원문과 현재 결과를 받아 초기 작업과 복구가 모두 종료됐는지 먼저 확인한다.
    private void refreshAggregate(Job job, SourceEpisode source) {
        if (job.state().equals("CANCELLED"))
            return;

        boolean originalActive = job.leaseUntil() > System.currentTimeMillis();
        boolean repairActive =
                jdbc.queryForObject("SELECT COUNT(*) FROM novel_repair WHERE cache_key=? AND state='RUNNING'",
                        Integer.class, job.cacheKey())
                > 0;
        long count = source.segments()
                             .stream()
                             .filter(s -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa()))
                             .count();
        String state = originalActive || repairActive ? "RUNNING"
                : job.results().size() == count       ? "SUCCEEDED"
                : job.results().isEmpty()             ? "FAILED"
                                                      : "PARTIAL";
        jdbc.update("UPDATE novel_translation_job SET state=?,event_sequence=event_sequence+1 WHERE cache_key=?", state,
                job.cacheKey());
    }

    // 저장된 작업의 리비전이 현재 원문으로 가리켜지는지 확인한다.
    private boolean sourceCurrent(Job job) {
        return jdbc
                .queryForList(
                        "SELECT revision FROM novel_source_current WHERE source_key=?", String.class, job.sourceKey())
                .contains(job.revision());
    }

    // 초기 실패 원인은 처음 기록한 값을 보존한다. 초기 시도가 이미 닫혔다면 오류 이력도 더 이상 갱신하지 않는다.
    private void recordInitialErrors(Job job, Map<String, String> errors) {
        var found = jdbc.queryForList(
                "SELECT errors_json FROM novel_initial_attempt WHERE cache_key=?", String.class, job.cacheKey());
        if (found.isEmpty()) {
            jdbc.update(
                    "INSERT INTO novel_initial_attempt(cache_key,state,errors_json,completed_at) VALUES(?,'RUNNING',?,0)",
                    job.cacheKey(), write(errors));
        } else {
            var recorded = new HashMap<>(map(found.getFirst()));
            errors.forEach(recorded::putIfAbsent);
            jdbc.update("UPDATE novel_initial_attempt SET errors_json=? WHERE cache_key=? AND completed_at=0",
                    write(recorded), job.cacheKey());
        }
    }

    // 복구 토큰과 실행 세대뿐 아니라 상태와 기한이 맞아야 쓰기 권한이 있다.
    private boolean repairOwns(Repair current, Repair owner) {
        return current.state().equals("RUNNING") && current.fence() == owner.fence()
                && java.util.Objects.equals(current.owner(), owner.owner())
                && current.leaseUntil() > System.currentTimeMillis();
    }
    private Repair repairById(String id) {
        return jdbc.queryForObject("SELECT * FROM novel_repair WHERE repair_id=?", repairMapper(), id);
    }
    private RowMapper<Repair> repairMapper() {
        return (rs, row)
                       -> new Repair(rs.getString("repair_id"), rs.getString("cache_key"), rs.getString("state"),
                               java.util.Arrays.asList(read(rs.getString("targets_json"), String[].class)),
                               map(rs.getString("results_json")), map(rs.getString("errors_json")),
                               rs.getString("owner_token"), rs.getLong("fence"), rs.getLong("lease_until"),
                               rs.getString("trace_id"));
    }

    // 초기 작업의 실행 토큰과 세대를 비교한다. 기한 확인이 필요한 호출은 현재 시각을 별도로 검사한다.
    private boolean owns(Job current, Job owner) {
        return current != null && "RUNNING".equals(current.state()) && current.fence() == owner.fence()
                && owner.owner().equals(current.owner());
    }

    private RowMapper<Job> mapper() {
        return (rs, row)
                       -> new Job(rs.getString("cache_key"), rs.getString("job_id"), rs.getString("source_key"),
                               rs.getString("revision"), rs.getLong("actor_id"), rs.getString("state"),
                               map(rs.getString("result_json")), map(rs.getString("errors_json")),
                               rs.getString("owner_token"), rs.getLong("fence"), rs.getLong("lease_until"),
                               rs.getLong("event_sequence"), rs.getInt("provider_calls"), rs.getLong("input_tokens"),
                               rs.getLong("output_tokens"));
    }

    private Map<String, String> map(String value) {
        try {
            return json.readValue(value, new TypeReference<>() {});
        } catch (Exception exception) {
            throw new NovelProblem("PERSISTED_DATA_INVALID", 500);
        }
    }

    private <T> T read(String value, Class<T> type) {
        try {
            return json.readValue(value, type);
        } catch (Exception exception) {
            throw new NovelProblem("PERSISTED_DATA_INVALID", 500);
        }
    }

    private String write(Object value) {
        try {
            return json.writeValueAsString(value);
        } catch (Exception exception) {
            throw new NovelProblem("PERSISTENCE_ENCODING_FAILED", 500);
        }
    }
}
