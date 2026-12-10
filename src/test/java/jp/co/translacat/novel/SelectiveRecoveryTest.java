package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.application.*;
import jp.co.translacat.novel.domain.*;
import jp.co.translacat.novel.infrastructure.persistence.NovelStore;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.*;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import java.util.*;
import static org.assertj.core.api.Assertions.*;

class SelectiveRecoveryTest {
    NovelStore store;
    JdbcTemplate jdbc;
    SourceEpisode source;
    NovelRepository.Job owner;
    EpisodeKey key = new EpisodeKey("syosyetu", "n123aa", "1");
    // 격리된 H2에 초기 원문과 실행 리스를 만들고 각 복구 테스트에서 같은 초기 조건을 재현한다.
    @BeforeEach
    void setup() {
        var ds = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(ds);
        jdbc = new JdbcTemplate(ds);
        store = new NovelStore(jdbc, new DataSourceTransactionManager(ds), new ObjectMapper());
        source = new SentenceSegmenter().segment(key, "題", List.of("猫。犬。鳥。"), null, null);
        store.saveSource(key, source, System.currentTimeMillis());
        store.create(key, source, 1, "cache", "start");
        owner = store.claim("cache", false, 60000).orElseThrow();
    }
    String id(int i) {
        return source.segments().get(i).id();
    }
    // 초기 스트림이 진행 중이어도 확정된 누락은 별도로 복구할 수 있으며 원래 스트림의 늦은 값이 복구 결과를 덮을 수 없다.
    @Test
    void confirmedHoleRepairsDuringOriginalStreamAndLateOriginalCannotOverwrite() {
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(id(1), "TRANSLATION_SCHEMA_INVALID"), 0, 0);
        var claim = store.claimRepair(owner, source, List.of(id(1)), "repair", "trace", 60000);
        assertThat(claim.claimed()).isTrue();
        assertThat(store.claimRepair(owner, source, List.of(id(1)), "other-tab", "trace", 60000).claimed()).isFalse();
        store.merge(owner, Map.of(id(1), "늦은 원래 값", id(2), "새"), Map.of(), 0, 0);
        assertThat(store.byCache("cache").orElseThrow().results()).doesNotContainKey(id(1));

        // 초기 응답이 인계 대상을 채우지 못한 것을 확인한 뒤 복구 소유자의 성공 값만 저장한다.
        assertThat(store.mergeRepair(claim.repair(), Map.of(id(1), "개"), Map.of(), 1, 1)).isTrue();
        store.finishRepair(claim.repair(), source);
        assertThat(store.byCache("cache").orElseThrow().state()).isEqualTo("RUNNING");
        store.finish(owner, source, false);
        assertThat(store.byCache("cache").orElseThrow().state()).isEqualTo("SUCCEEDED");
        assertThat(store.initialAttemptState(owner)).isEqualTo("PARTIAL");
        assertThat(jdbc.queryForObject(
                           "SELECT errors_json FROM novel_initial_attempt WHERE cache_key='cache'", String.class))
                .contains("TRANSLATION_SCHEMA_INVALID");
        assertThat(store.byCache("cache").orElseThrow().results())
                .containsEntry(id(0), "고양이")
                .containsEntry(id(1), "개");
    }
    // 결과를 기다리는 문장은 복구할 수 없고, 이미 성공한 문장의 복구는 작업을 만들지 않는다.
    @Test
    void pendingIsNotRepairableAndReadyIsNoOp() {
        assertThatThrownBy(() -> store.claimRepair(owner, source, List.of(id(1)), "pending", "trace", 60000))
                .hasMessage("SEGMENT_STILL_PENDING");
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(), 0, 0);
        assertThat(store.claimRepair(owner, source, List.of(id(0)), "ready", "trace", 60000).claimed()).isFalse();
    }
    // 초기 실행이 PARTIAL로 종료됐어도 복구 소유자가 살아 있으면 다른 인스턴스의 원래 실행 예약이 거절된다.
    @Test
    void activeRepairOfTerminalPartialBlocksOriginalStartAndRetryFromAnotherInstance() {
        store.merge(owner, Map.of(id(0), "고양이", id(2), "새"), Map.of(id(1), "TAIL_INTERRUPTED"), 0, 0);
        store.finish(owner, source, false);
        var repair = store.claimRepair(owner, source, List.of(id(1)), "repair", "trace", 60000).repair();
        var second = new NovelStore(jdbc, new DataSourceTransactionManager(jdbc.getDataSource()), new ObjectMapper());

        // 초기 A lease는 끝났어도 복구 소유자가 살아 있는 동안 일반 start가 새 A를 만들지 못한다.
        assertThat(second.claim("cache", false, 60000)).isEmpty();
        assertThat(second.claim("cache", true, 60000)).isEmpty();
        assertThat(store.reserveRepairCall(repair)).isTrue();
        assertThat(store.byCache("cache").orElseThrow().providerCalls()).isEqualTo(1);
        assertThat(store.mergeRepair(repair, Map.of(id(1), "개"), Map.of(), 1, 1)).isTrue();
        store.finishRepair(repair, source);
        assertThat(second.claim("cache", false, 60000)).isEmpty();
        assertThat(store.byCache("cache").orElseThrow().state()).isEqualTo("SUCCEEDED");
        assertThat(store.initialAttemptState(owner)).isEqualTo("PARTIAL");
    }
    // 복구 진행 중에는 기존 리스의 정상 문장 병합은 허용하고, 리스가 만료됐을 때 새 초기 실행으로 인계받는 것은 거절한다.
    @Test
    void activeHoleRepairBlocksExpiredOriginalReclaimWithoutBlockingHealthyOriginal() {
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(id(1), "HOLE"), 0, 0);
        var repair = store.claimRepair(owner, source, List.of(id(1)), "repair", "trace", 60000).repair();
        assertThat(store.merge(owner, Map.of(id(2), "새"), Map.of(), 0, 0)).isTrue();
        jdbc.update("UPDATE novel_translation_job SET lease_until=0 WHERE cache_key='cache'");
        assertThat(store.claim("cache", false, 60000)).isEmpty();
        assertThat(store.reserveRepairCall(repair)).isTrue();
        assertThat(store.byCache("cache").orElseThrow().results())
                .containsEntry(id(0), "고양이")
                .containsEntry(id(2), "새");
    }
    // 복구가 없으면 만료 초기 리스를 새 실행이 가져갈 수 있고, 이전 소유자의 호출 예약은 거절한다.
    @Test
    void expiredOriginalWithoutRepairRetainsExistingReclaimBehavior() {
        jdbc.update("UPDATE novel_translation_job SET lease_until=0 WHERE cache_key='cache'");

        // 리스만 만료시킨 뒤 새 소유권은 얻을 수 있고 이전 토큰은 사용할 수 없는지 각각 확인한다.
        assertThat(store.claim("cache", false, 60000)).isPresent();
        assertThat(store.reserveCall(owner)).isFalse();
    }
    // 복구에 넘긴 문장을 취소한 뒤 초기 실행을 다시 시작할 수 없으며, 명시적 복구는 누락된 문장만 가져간다.
    @Test
    void cancelledHandoffCannotRestartOriginalButExplicitRepairResumesOnlyMissingTargets() {
        store.merge(owner, Map.of(id(0), "고양이", id(2), "새"), Map.of(id(1), "TAIL"), 0, 0);
        store.finish(owner, source, false);
        var oldRepair = store.claimRepair(owner, source, List.of(id(1)), "first-repair", "trace", 60000).repair();
        store.cancel(key, owner.id(), 1, source);

        // 인계한 target는 원래 A의 신규 실행이 아니라 명시적 복구로만 다시 소유할 수 있다.
        assertThat(store.claim("cache", true, 60000)).isEmpty();
        var resumed = store.claimRepair(owner, source, List.of(id(0), id(1), id(2)), "resume-repair", "trace", 60000)
                              .repair();
        assertThat(resumed.targetIds()).containsExactly(id(1));
        assertThat(store.mergeRepair(oldRepair, Map.of(id(1), "과거"), Map.of(), 0, 0)).isFalse();
        assertThat(store.mergeRepair(resumed, Map.of(id(1), "개"), Map.of(), 0, 0)).isTrue();
        store.finishRepair(resumed, source);
        assertThat(store.byCache("cache").orElseThrow().state()).isEqualTo("SUCCEEDED");
        assertThat(store.byCache("cache").orElseThrow().results())
                .containsEntry(id(0), "고양이")
                .containsEntry(id(1), "개")
                .containsEntry(id(2), "새");
        assertThat(store.initialAttemptState(owner)).isEqualTo("PARTIAL");
    }
    // 인계한 복구 대상이 없으면 취소한 초기 작업을 명시 재시도로 다시 확보할 수 있다.
    @Test
    void cancelledOriginalWithoutHandoffStillAllowsExplicitOriginalRetry() {
        store.cancel(key, owner.id(), 1, source);
        assertThat(store.claim("cache", true, 60000)).isPresent();
        assertThat(store.reserveCall(owner)).isFalse();
    }
    // 작업 취소로 기존 복구가 결과를 쓰지 못하게 하고, 이미 완료한 정상 문장은 그대로 읽을 수 있는지 확인한다.
    @Test
    void cancellationAndSourceChangeFenceRepairAndPreserveGoodValues() {
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(id(1), "TAIL_INTERRUPTED"), 0, 0);
        var repair = store.claimRepair(owner, source, List.of(id(1)), "repair", "trace", 60000).repair();
        store.cancel(key, owner.id(), 1, source);
        assertThat(store.mergeRepair(repair, Map.of(id(1), "개"), Map.of(), 1, 1)).isFalse();
        assertThat(store.byCache("cache").orElseThrow().results()).containsOnlyKeys(id(0));
    }
    // 공급자 완료 확인 전에도 이미 수용한 초기 문장은 같은 ID의 늦은 값으로 변경하지 않는다.
    @Test
    void acceptedOriginalValuesAreImmutableEvenBeforeProviderCompletion() {
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(), 0, 0);
        store.merge(owner, Map.of(id(0), "변경"), Map.of(), 0, 0);
        assertThat(store.byCache("cache").orElseThrow().results()).containsEntry(id(0), "고양이");
    }
    // 재시작 뒤 만료 복구의 늦은 병합을 거절하고 재등록한 복구에는 아직 성공하지 않은 문장만 할당한다.
    @Test
    void restartExpiredRepairCannotAcceptLateResultAndNewAttemptOnlyRequestsStillMissing() {
        store.merge(owner, Map.of(id(0), "고양이"), Map.of(id(1), "TAIL", id(2), "TAIL"), 0, 0);
        store.finish(owner, source, false);
        var repair = store.claimRepair(owner, source, List.of(id(1), id(2)), "first", "trace", 60000).repair();
        store.mergeRepair(repair, Map.of(id(1), "개"), Map.of(), 1, 1);
        jdbc.update("UPDATE novel_repair SET lease_until=0 WHERE repair_id=?", repair.id());
        store.expireAbandoned(store.byCache("cache").orElseThrow(), source);
        assertThat(store.mergeRepair(repair, Map.of(id(2), "과거"), Map.of(), 1, 1)).isFalse();
        var resumed = store.claimRepair(owner, source, List.of(id(1), id(2)), "second", "trace", 60000).repair();

        // 이전 복구가 확정한 문장은 제외하고 남은 문장만 새 복구에 들어갔는지 대조한다.
        assertThat(resumed.targetIds()).containsExactly(id(2));
        store.mergeRepair(resumed, Map.of(id(2), "새"), Map.of(), 1, 1);
        store.finishRepair(resumed, source);
        assertThat(store.byCache("cache").orElseThrow().state()).isEqualTo("SUCCEEDED");
        assertThat(store.initialAttemptState(owner)).isEqualTo("PARTIAL");
    }
    // 존재하지 않는 문장 ID를 요청할 수 없고 새 원문이 확정된 뒤에는 기존 복구의 호출 예약과 결과 저장을 막는다.
    @Test
    void differentSourceCannotAcceptRepairAndUnknownIdsAreRejected() {
        store.merge(owner, Map.of(), Map.of(id(1), "TAIL"), 0, 0);
        assertThatThrownBy(() -> store.claimRepair(owner, source, List.of("wrong-id"), "bad", "trace", 60000))
                .hasMessage("SEGMENT_NOT_FOUND");
        var repair = store.claimRepair(owner, source, List.of(id(1)), "first", "trace", 60000).repair();
        var changed = new SentenceSegmenter().segment(key, "題", List.of("別の本文。"), null, null);
        store.saveSource(key, changed, System.currentTimeMillis() + 1000);
        assertThat(store.reserveRepairCall(repair)).isFalse();
        assertThat(store.mergeRepair(repair, Map.of(id(1), "개"), Map.of(), 1, 1)).isFalse();
    }

    // 저장 실패 후 이미 검증된 번역만 다시 저장한다. 다른 사용자 요청과 완료된 문장의 재요청은 공급자 호출을 만들지 않는다.
    @Test
    void validatedResultWhoseDbCommitFailedIsPersistedWithoutAnotherModelCall() throws Exception {
        var broken = org.mockito.Mockito.spy(store);
        var failWrites = new java.util.concurrent.atomic.AtomicBoolean(true);
        // 첫 문장이 포함된 쓰기만 제어된 장애로 실패하게 해 다른 저장소 동작은 그대로 시험한다.
        org.mockito.Mockito
                .doAnswer(invocation -> {
                    Map<String, String> values = invocation.getArgument(1);
                    if (failWrites.get() && values.containsKey(id(0)))
                        throw new org.springframework.dao.DataAccessResourceFailureException(
                                "synthetic storage outage");
                    return invocation.callRealMethod();
                })
                .when(broken)
                .merge(org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyMap(),
                        org.mockito.ArgumentMatchers.anyMap(), org.mockito.ArgumentMatchers.anyLong(),
                        org.mockito.ArgumentMatchers.anyLong());
        var calls = new java.util.concurrent.atomic.AtomicInteger();
        NovelPorts.Ai ai = new NovelPorts.Ai() {
            public String model() {
                return "test";
            }
            public String speechModel() {
                return "speech";
            }
            public boolean progressiveAEnabled() {
                return true;
            }
            public NovelPorts.Translation translate(
                    String trace, List<SourceEpisode.Segment> items, List<String> context, long left) {
                calls.incrementAndGet();
                throw new AssertionError("No regeneration of retained result");
            }
            public NovelPorts.Speech synthesize(String trace, String text, String language, long left) {
                throw new AssertionError();
            }
            // 정상 번역을 문장별로 먼저 전달해 후속 저장이 실패해도 이미 검증한 데이터를 사용할 수 있게 한다.
            public NovelPorts.Translation translateProgressive(String trace, String callId,
                    List<SourceEpisode.Segment> items, List<String> context, Map<String, String> glossary, long left,
                    TranslationOptions.ResponseShape shape, TranslationOptions.ValidationPolicy validation,
                    TranslationOptions.AnnotationPolicy annotation,
                    java.util.function.BiConsumer<SourceEpisode.Segment, String> onValue,
                    java.util.function.BiConsumer<SourceEpisode.Segment, String> onError) {
                calls.incrementAndGet();
                for (var item : items)
                    onValue.accept(item, "정상 번역 " + item.order());
                throw new NovelProblem("PROGRESSIVE_PROVIDER_INCOMPLETE", 502);
            }
        };
        var query = new NovelQueryService(broken, ignored -> { throw new AssertionError(); }, ai, 600);
        var commands = new NovelCommandService(broken, query, ai, 5000);
        try {
            var started = commands.start(key, 2, source.revision(), "storage-failure", false);
            ReaderSnapshot partial = await(query, 2, started.jobId());
            assertThat(partial.segments().getFirst().errorCode()).isEqualTo("DB_PERSISTENCE_FAILED");
            assertThat(partial.completedSegments()).isEqualTo(2);

            // 먼저 저장 장애를 해제한 뒤 같은 문장만 복구한다. 공급자 호출 카운터를 유지해야 재합성이 없었음을 확인할 수 있다.
            failWrites.set(false);
            commands.repair(key, 2, started.jobId(), source.revision(), "storage-only-repair", id(0));
            var repaired = await(query, 2, started.jobId());
            assertThat(repaired.durableComplete()).isTrue();
            assertThat(repaired.initialAttemptState()).isEqualTo("PARTIAL");
            assertThat(calls.get()).isEqualTo(1);
            assertThat(repaired.segments().getFirst().ko()).isEqualTo("정상 번역 0");
            assertThatThrownBy(() -> commands.repair(key, 3, started.jobId(), source.revision(), "foreign", id(0)))
                    .hasMessage("JOB_NOT_FOUND");
            commands.repair(key, 2, started.jobId(), source.revision(), "already-ready", id(0));
            assertThat(calls.get()).isEqualTo(1);
        } finally {
            commands.close();
        }
    }

    // 테스트용 작업의 상태를 제한 시간 동안 조회하고 대기나 실행이 아닌 상태를 반환한다.
    private ReaderSnapshot await(NovelQueryService query, long actor, String jobId) throws Exception {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < end) {
            var snapshot = query.status(key, actor, jobId);
            if (!List.of("RUNNING", "QUEUED").contains(snapshot.state()))
                return snapshot;
            Thread.sleep(10);
        }
        throw new AssertionError("Recovery did not reach bounded terminal state");
    }
}
