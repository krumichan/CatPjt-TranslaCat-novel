package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.application.*;
import jp.co.translacat.novel.domain.*;
import jp.co.translacat.novel.infrastructure.persistence.NovelStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.*;

class PersistenceAndJobTest {
    private DriverManagerDataSource datasource;
    private NovelStore store;
    private NovelCommandService commands;
    private final EpisodeKey key = new EpisodeKey("syosyetu", "n123aa", "1");
    private final SentenceSegmenter segmenter = new SentenceSegmenter();

    @BeforeEach
    void setup() {
        datasource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(datasource);
        store = newStore();
    }

    @AfterEach
    void stopWorkers() {
        if (commands != null) {
            commands.close();
        }
    }

    private NovelStore newStore() {
        return new NovelStore(
                new JdbcTemplate(datasource), new DataSourceTransactionManager(datasource), new ObjectMapper());
    }

    @Test
    void allVisibleSentencesRemainPartialUntilWholeProviderResponseIsVerified() {
        SourceEpisode source = save("猫。犬。");
        String cache = new TranslationPolicy().cacheKey(key, source, 1, "progressive-a-v1");
        store.create(key, source, 1, cache, "start-progressive");
        var owner = store.claim(cache, false, 60_000).orElseThrow();
        for (var segment : source.segments()) {
            assertThat(store.merge(owner, Map.of(segment.id(), "번역"), Map.of(), 0, 0)).isTrue();
        }
        store.finish(owner, source, false);
        assertThat(store.byCache(cache).orElseThrow().state()).isEqualTo("PARTIAL");
        assertThat(store.byCache(cache).orElseThrow().results()).hasSize(source.segments().size());
    }

    @Test
    void twoRepositoryInstancesCoalesceAndFenceLateOwnersAcrossRestart() throws Exception {
        // 준비
        SourceEpisode source = save("猫。犬。");
        NovelStore second = newStore();
        String cache = new TranslationPolicy().cacheKey(key, source, 1, "test-openai");
        NovelStore.Job job = store.create(key, source, 1, cache, "start");
        var pool = Executors.newFixedThreadPool(2);
        CountDownLatch start = new CountDownLatch(1);

        // 실행: 별도 repository/connection이 동시에 lease를 요청한다.
        var a = pool.submit(() -> {
            start.await();
            return store.claim(cache, false, 60_000);
        });
        var b = pool.submit(() -> {
            start.await();
            return second.claim(cache, false, 60_000);
        });
        start.countDown();
        var first = a.get();
        var other = b.get();
        NovelStore.Job owner = first.orElseGet(other::orElseThrow);
        pool.shutdownNow();

        // 검증
        assertThat(first.isPresent() ^ other.isPresent()).isTrue();
        assertThat(second.create(key, source, 1, cache, "other-request").id()).isEqualTo(job.id());
        assertThatThrownBy(() -> second.byId(key, job.id(), 2)).hasMessage("JOB_NOT_FOUND");
        assertThatThrownBy(() -> second.create(key, source, 1, "changed-cache", "start"))
                .hasMessage("IDEMPOTENCY_CONFLICT");

        // 실행: 만료/재시작 후 새 fencing token으로 인계한다.
        new JdbcTemplate(datasource).update("UPDATE novel_translation_job SET lease_until=0 WHERE cache_key=?", cache);
        NovelStore.Job replacement = newStore().claim(cache, false, 60_000).orElseThrow();

        // 검증: 과거 호출이 늦게 도착해도 새 owner 결과를 덮을 수 없다.
        assertThat(replacement.fence()).isGreaterThan(owner.fence());
        assertThat(store.merge(owner, Map.of(source.segments().getFirst().id(), "옛 결과"), Map.of(), 1, 1)).isFalse();
        assertThat(second.merge(replacement, Map.of(source.segments().getFirst().id(), "새 결과"), Map.of(), 1, 1))
                .isTrue();
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(datasource);
        assertThat(newStore().byCache(cache).orElseThrow().results()).containsValue("새 결과");
        assertThat(newStore().revision(key, source.revision())).isEqualTo(source);
    }

    @Test
    void staleSourceCannotOverwriteCurrentOrStoreLateTranslation() {
        // 준비
        SourceEpisode old = save("옛 본문。");
        String cache = new TranslationPolicy().cacheKey(key, old, 1, "test-openai");
        store.create(key, old, 1, cache, "old");
        NovelStore.Job owner = store.claim(cache, false, 60_000).orElseThrow();
        SourceEpisode next = segmenter.segment(key, "題", List.of("새 본문。"), null, null);

        // 실행
        store.saveSource(key, next, System.currentTimeMillis() + 1000);
        store.saveSource(key, old, 1);
        boolean accepted = store.merge(owner, Map.of(old.segments().getFirst().id(), "늦은 번역"), Map.of(), 2, 3);

        // 검증
        assertThat(store.current(key).orElseThrow().source()).isEqualTo(next);
        assertThat(accepted).isFalse();
        assertThat(store.byCache(cache).orElseThrow().state()).isEqualTo("CANCELLED");
        assertThat(store.revision(key, old.revision())).isEqualTo(old);
    }

    @Test
    void sameTimestampCannotRegressSourceAndMetadataRefreshDoesNotDropOrRetranslateBody() {
        // 준비
        SourceEpisode old = segmenter.segment(key, "옛 제목", List.of("猫。"), null, null);
        SourceEpisode next = segmenter.segment(key, "새 제목", List.of("犬。"), null, "2");
        store.saveSource(key, next, 1000);

        // 실행 및 검증: 동일 wall clock millisecond의 늦은 값은 첫 snapshot을 덮지 않는다.
        store.saveSource(key, old, 1000);
        assertThat(store.current(key).orElseThrow().source()).isEqualTo(next);

        // 실행: 본문 revision이 같은 제목/이웃 정보 갱신을 별도 current snapshot에 보관한다.
        SourceEpisode metadata = segmenter.segment(key, "변경된 제목", List.of("犬。"), "1", "3");
        store.saveSource(key, metadata, 2000);

        // 검증
        assertThat(metadata.revision()).isEqualTo(next.revision());
        assertThat(store.current(key).orElseThrow().source()).isEqualTo(metadata);
        assertThat(store.revision(key, next.revision())).isEqualTo(next);
    }

    @Test
    void glossaryIsActorAndWorkScopedVersionedAndCannotExposeStalePolicyJobs() throws Exception {
        // 준비
        SourceEpisode source = save("花と蒼太は歩いた。");
        FakeAi ai = new FakeAi();
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 10_000);
        ReaderSnapshot before = commands.start(key, 1, source.revision(), "before-glossary", false);
        await(query, before.jobId());

        // 실행: 관리자가 작품 범위에서 정한 용어만 고정한다.
        var glossary = store.saveGlossary(key, 1, "empty-v1", Map.of("花", "하나", "蒼太", "소타"));

        // 검증
        assertThat(glossary.version()).matches("[a-f0-9]{64}");
        assertThat(store.glossary(new EpisodeKey("syosyetu", "n123aa", "2"), 1)).isEqualTo(glossary);
        assertThat(store.glossary(key, 2).terms()).isEmpty();
        assertThat(query.reader(key, 1).state()).isEqualTo("SOURCE_READY");
        assertThat(query.reader(key, 1).glossaryVersion()).isEqualTo(glossary.version());
        assertThatThrownBy(() -> query.status(key, 1, before.jobId())).hasMessage("TRANSLATION_POLICY_CHANGED");
        assertThatThrownBy(() -> store.saveGlossary(key, 1, "empty-v1", Map.of()))
                .hasMessage("GLOSSARY_VERSION_CHANGED");
        assertThat(store.byId(key, before.jobId(), 1).state()).isEqualTo("SUCCEEDED");

        // 실행/검증: 정렬이 다른 같은 용어는 같은 version이며 원래 cache도 삭제하지 않는다.
        assertThat(store.saveGlossary(key, 1, glossary.version(), Map.of("蒼太", "소타", "花", "하나")).version())
                .isEqualTo(glossary.version());
        ReaderSnapshot after = commands.start(key, 1, source.revision(), "after-glossary", false);
        assertThat(after.jobId()).isNotEqualTo(before.jobId());
        assertThat(await(query, after.jobId()).state()).isEqualTo("SUCCEEDED");
    }

    @Test
    void statusAfterCrashExpiresLeaseAndManualRetryKeepsPriorSuccess() {
        // 준비
        SourceEpisode source = save("猫。犬。");
        FakeAi ai = new FakeAi();
        String cache = new TranslationPolicy().cacheKey(key, source, 1, ai.model());
        store.create(key, source, 1, cache, "crash");
        NovelRepository.Job owner = store.claim(cache, false, 60_000).orElseThrow();
        store.merge(owner, Map.of(source.segments().getFirst().id(), "고양이"), Map.of(), 1, 1);
        new JdbcTemplate(datasource).update("UPDATE novel_translation_job SET lease_until=0 WHERE cache_key=?", cache);

        // 실행
        ReaderSnapshot expired = query(ai).status(key, 1, owner.id());

        // 검증
        assertThat(expired.state()).isEqualTo("PARTIAL");
        assertThat(expired.segments().getLast().errorCode()).isEqualTo("JOB_LEASE_EXPIRED");
        assertThat(store.merge(owner, Map.of(source.segments().getLast().id(), "늦은 결과"), Map.of(), 1, 1)).isFalse();
        NovelRepository.Job replacement = store.claim(cache, true, 60_000).orElseThrow();
        assertThat(replacement.results()).containsEntry(source.segments().getFirst().id(), "고양이");
    }

    @Test
    void audioConcurrentDuplicateAndWarmRequestsSynthesizeOnlyOnce() throws Exception {
        // 준비: 여러 실행 스레드가 같은 사용자/원문/음성 key를 동시에 요청한다.
        SourceEpisode source = save("猫がいた。");
        FakeAi ai = new FakeAi();
        NovelAudioService audio = new NovelAudioService(store, query(ai), ai);
        var executor = Executors.newFixedThreadPool(12);
        var gate = new CountDownLatch(1);
        List<java.util.concurrent.Future<NovelAudioService.Audio>> requests = new java.util.ArrayList<>();
        for (int i = 0; i < 24; i++) {
            requests.add(executor.submit(() -> {
                gate.await();
                return audio.synthesize(key, 1, source.revision(), source.segments().getFirst().id(), "ja", 0);
            }));
        }

        // 실행
        gate.countDown();
        for (var request : requests) {
            assertThat(request.get(3, TimeUnit.SECONDS).partCount()).isEqualTo(1);
        }
        audio.synthesize(key, 1, source.revision(), source.segments().getFirst().id(), "ja", 0);
        executor.shutdownNow();

        // 검증
        assertThat(ai.speechCalls.get()).isEqualTo(1);
    }

    @Test
    void exhaustedJobCannotBeRestartedOrReportedAsAnotherTimeout() {
        // 준비
        SourceEpisode source = save("猫。");
        FakeAi ai = new FakeAi();
        String cache = new TranslationPolicy().cacheKey(key, source, 1, ai.model());
        store.create(key, source, 1, cache, "budget-start");
        new JdbcTemplate(datasource)
                .update("UPDATE novel_translation_job SET provider_calls=256,state='FAILED' WHERE cache_key=?", cache);
        commands = new NovelCommandService(store, query(ai), ai, 10_000);

        // 실행 및 검증
        assertThatThrownBy(() -> commands.start(key, 1, source.revision(), "budget-retry", true))
                .hasMessage("JOB_CALL_BUDGET_EXHAUSTED");
        assertThat(ai.calls.get()).isZero();
    }

    @Test
    void retiredExecutionPolicyCacheIsPreservedButNotServedAsCurrentTranslation() throws Exception {
        // 준비: 이전 전송/번역 정책에서 실제 판정된 의미 반전 결과를 과거 작업으로 재현한다.
        SourceEpisode source = save("凛は帰りたくなかったのではない。");
        FakeAi ai = new FakeAi();
        String retiredCache = SentenceSegmenter.hash(String.join("|", key.value(), source.revision(),
                source.segmentationVersion(), "ko", "novel-ko-v1", "segment-items-v1", "empty-v1", ai.model(), "1"));
        NovelRepository.Job retired = store.create(key, source, 1, retiredCache, "retired-policy");
        NovelRepository.Job owner = store.claim(retiredCache, false, 60_000).orElseThrow();
        String incorrect = "린은 돌아가고 싶었던 것이 아니었다.";
        store.merge(owner, Map.of(source.segments().getFirst().id(), incorrect), Map.of(), 10, 10);
        store.finish(owner, source);
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 10_000);

        // 실행 및 검증: revision이 같아도 정책/schema가 달라지면 과거 완료 cache를 반환하지 않는다.
        assertThat(query.reader(key, 1).state()).isEqualTo("SOURCE_READY");
        assertThatThrownBy(() -> query.status(key, 1, retired.id())).hasMessage("TRANSLATION_POLICY_CHANGED");
        assertThat(store.byId(key, retired.id(), 1).results()).containsValue(incorrect);

        // 실행 및 검증: 새 작업은 새 cache를 사용하고 기존 결과를 삭제하거나 고쳐 쓰지 않는다.
        ReaderSnapshot replacement = commands.start(key, 1, source.revision(), "corrected-policy", false);
        assertThat(replacement.jobId()).isNotEqualTo(retired.id());
        assertThat(await(query, replacement.jobId()).state()).isEqualTo("SUCCEEDED");
        assertThat(store.byId(key, retired.id(), 1).results()).containsValue(incorrect);
    }

    @Test
    void warmReadAndDuplicateStartHaveZeroExtraProviderCalls() throws Exception {
        // 준비
        SourceEpisode source = save("猫。犬。鳥。");
        FakeAi ai = new FakeAi();
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 10_000);

        // 실행
        ReaderSnapshot started = commands.start(key, 1, source.revision(), "same", false);
        commands.start(key, 1, source.revision(), "duplicate", false);
        ReaderSnapshot done = await(query, started.jobId());
        commands.start(key, 1, source.revision(), "warm", false);
        ReaderSnapshot warm = query.reader(key, 1);

        // 검증
        assertThat(done.state()).isEqualTo("SUCCEEDED");
        assertThat(done.completedSegments()).isEqualTo(done.totalSegments());
        assertThat(warm.durableComplete()).isTrue();
        assertThat(ai.calls.get()).isEqualTo(1);
        assertThat(store.byId(key, started.jobId(), 1).providerCalls()).isEqualTo(1);
    }

    @Test
    void failureOnlyRetryRetainsSuccessfulChunkAndNeverRetriesRefusal() throws Exception {
        // 준비: 2개 이상의 토큰 청크 중 마지막 청크만 실패한다.
        SourceEpisode source = save(("猫".repeat(500) + "。").repeat(5));
        FakeAi ai = new FakeAi();
        ai.failLast = true;
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 10_000);

        // 실행 및 검증: 자동 재시도 1회 후 부분 실패가 유지된다.
        ReaderSnapshot initial = commands.start(key, 1, source.revision(), "first", false);
        ReaderSnapshot partial = await(query, initial.jobId());
        assertThat(partial.state()).isEqualTo("PARTIAL");
        int previousCalls = ai.calls.get();
        Map<String, String> saved = new HashMap<>(store.byId(key, initial.jobId(), 1).results());

        // 실행: 명시적 진단 재시도는 실패한 청크만 보낸다.
        ai.failLast = false;
        commands.start(key, 1, source.revision(), "retry", true);
        ReaderSnapshot repaired = await(query, initial.jobId());

        // 검증
        assertThat(repaired.state()).isEqualTo("SUCCEEDED");
        assertThat(ai.calls.get() - previousCalls).isEqualTo(1);
        assertThat(store.byId(key, initial.jobId(), 1).results()).containsAllEntriesOf(saved);

        // 실행 및 검증: 새로운 원문의 명시적 refusal은 자동/수동 우회를 허용하지 않는다.
        SourceEpisode refusedSource = save("拒否してください。");
        ai.refuse = true;
        int beforeRefusal = ai.calls.get();
        ReaderSnapshot refused = commands.start(key, 1, refusedSource.revision(), "refused", false);
        assertThat(await(query, refused.jobId()).state()).isEqualTo("FAILED");
        assertThat(ai.calls.get() - beforeRefusal).isEqualTo(1);
        assertThatThrownBy(() -> commands.start(key, 1, refusedSource.revision(), "refusal-retry", true))
                .hasMessage("PROVIDER_REFUSAL");
    }

    @Test
    void progressivePartialCannotBePromotedBySuffixOnlyRetry() {
        SourceEpisode source = save("猫が来た。犬が去った。");
        FakeAi ai = new FakeAi() {
            @Override
            public boolean progressiveAEnabled() {
                return true;
            }
            @Override
            public String executionIdentity() {
                return "test-openai|progressive-a-v1";
            }
        };
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 10_000);
        String cache = query.cacheKey(key, source, 1, store.glossary(key, 1).version());
        store.create(key, source, 1, cache, "initial");
        var owner = store.claim(cache, false, 10_000).orElseThrow();
        store.merge(owner, Map.of(source.segments().getFirst().id(), "고양이가 왔다."), Map.of(), 0, 0);
        store.finish(owner, source, false);

        assertThat(store.byCache(cache).orElseThrow().state()).isEqualTo("PARTIAL");
        assertThatThrownBy(() -> commands.start(key, 1, source.revision(), "retry", true))
                .hasMessage("PROGRESSIVE_PARTIAL_RETRY_UNSUPPORTED");
        assertThat(ai.calls.get()).isZero();
        assertThat(store.byCache(cache).orElseThrow().results()).containsKey(source.segments().getFirst().id());
    }

    @Test
    void deadlineBlocksRetryAndLateResultsAndKoreanAudioNeverFallsBackToSource() throws Exception {
        // 준비
        SourceEpisode source = save("長い待ち時間。");
        FakeAi ai = new FakeAi();
        ai.delayMillis = 400;
        NovelQueryService query = query(ai);
        commands = new NovelCommandService(store, query, ai, 120);
        NovelAudioService audio = new NovelAudioService(store, query, ai);

        // 실행 및 검증
        assertThatThrownBy(
                () -> audio.synthesize(key, 1, source.revision(), source.segments().getFirst().id(), "ko", 0))
                .hasMessage("TRANSLATION_NOT_READY");
        ReaderSnapshot started = commands.start(key, 1, source.revision(), "timeout", false);
        ReaderSnapshot failed = await(query, started.jobId());
        Thread.sleep(450);
        assertThat(failed.state()).isEqualTo("FAILED");
        assertThat(query.status(key, 1, started.jobId()).completedSegments()).isZero();
        assertThat(ai.calls.get()).isLessThanOrEqualTo(1);
    }

    private SourceEpisode save(String paragraph) {
        SourceEpisode source = segmenter.segment(key, "題", List.of(paragraph), null, null);
        return store.saveSource(key, source, System.currentTimeMillis());
    }

    @Test
    void realCommandUsesTenConcurrentCallsAndPersistsPlanTraceWithoutSourceContent() throws Exception {
        var source = save("猫が歩いた。".repeat(20));
        var entered = new CountDownLatch(10);
        AtomicInteger active = new AtomicInteger(), maximum = new AtomicInteger(), calls = new AtomicInteger();
        NovelPorts.Ai ai = new NovelPorts.Ai() {
            public String model() {
                return "test-openai";
            }
            public String speechModel() {
                return "test-speech";
            }
            public NovelPorts.Translation translate(
                    String id, List<SourceEpisode.Segment> items, List<String> context, long remaining) {
                calls.incrementAndGet();
                maximum.accumulateAndGet(active.incrementAndGet(), Math::max);
                entered.countDown();
                try {
                    assertThat(entered.await(2, TimeUnit.SECONDS)).isTrue();
                } catch (InterruptedException interrupted) {
                    throw new AssertionError(interrupted);
                } finally {
                    active.decrementAndGet();
                }
                Map<String, String> result = new HashMap<>();
                items.forEach(s -> result.put(s.id(), "고양이가 걸었다."));
                return new NovelPorts.Translation(result, "openai", model(), 10, 10);
            }
            public NovelPorts.Speech synthesize(String id, String text, String language, long remaining) {
                throw new AssertionError("Translation must not synthesize");
            }
        };
        var query = new NovelQueryService(store, ignored -> {
            throw new AssertionError();
        }, ai, 600, new jp.co.translacat.novel.application.NovelExecutionSettings(10, 10, "BALANCED", "SMALL"));
        commands = new NovelCommandService(store, query, ai, 5000);
        String trace = "b1111111-1111-4111-8111-111111111111";
        jp.co.translacat.novel.application.RequestTrace.begin(trace);
        ReaderSnapshot started;
        try {
            started = commands.start(key, 1, source.revision(), "ten-way", false);
        } finally {
            jp.co.translacat.novel.application.RequestTrace.clear();
        }
        ReaderSnapshot done = await(query, started.jobId());
        assertThat(done.state()).isEqualTo("SUCCEEDED");
        assertThat(calls.get()).isEqualTo(10);
        assertThat(maximum.get()).isEqualTo(10);
        assertThat(done.runTraceId()).isEqualTo(trace);
        assertThat(done.execution())
                .containsEntry("requestedN", 10)
                .containsEntry("actualN", 10)
                .containsEntry("effectiveC", 10);
        assertThat(done.progress().completedSourceCodePoints()).isEqualTo(done.progress().sourceCodePoints());
        assertThat(done.progress().contiguousPrefixCodePoints()).isEqualTo(done.progress().sourceCodePoints());
        assertThat(new ObjectMapper().writeValueAsString(done.execution()))
                .doesNotContain("猫が歩いた", "고양이가 걸었다");
        commands.start(key, 1, source.revision(), "ten-way-warm", false);
        assertThat(calls.get()).isEqualTo(10);
    }

    @Test
    void lateChunkAndPrefixProgressAreDistinctAndDifferentPolicyDoesNotDeletePriorJob() throws Exception {
        SourceEpisode source = save("猫。".repeat(10));
        var releaseFirst = new CountDownLatch(1);
        NovelPorts.Ai ai = new NovelPorts.Ai() {
            public String model() {
                return "test-openai";
            }
            public String speechModel() {
                return "test-speech";
            }
            public NovelPorts.Translation translate(
                    String id, List<SourceEpisode.Segment> items, List<String> context, long remaining) {
                if (items.getFirst().order() == 0) {
                    try {
                        releaseFirst.await(2, TimeUnit.SECONDS);
                    } catch (InterruptedException exception) {
                        Thread.currentThread().interrupt();
                    }
                }
                Map<String, String> result = new HashMap<>();
                items.forEach(s -> result.put(s.id(), "고양이"));
                return new NovelPorts.Translation(result, "openai", model(), 10, 10);
            }
            public NovelPorts.Speech synthesize(String id, String text, String language, long remaining) {
                throw new AssertionError();
            }
        };
        var settings = new jp.co.translacat.novel.application.NovelExecutionSettings(5, 5, "BALANCED", "SMALL");
        var query = new NovelQueryService(store, ignored -> { throw new AssertionError(); }, ai, 600, settings);
        commands = new NovelCommandService(store, query, ai, 5000);
        var started = commands.start(key, 1, source.revision(), "prefix", false);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        ReaderSnapshot partial = query.status(key, 1, started.jobId());
        while (partial.completedSegments() < 8 && System.nanoTime() < end) {
            Thread.sleep(10);
            partial = query.status(key, 1, started.jobId());
        }
        assertThat(partial.progress().completedSourceCodePoints()).isEqualTo(16);
        assertThat(partial.progress().contiguousPrefixCodePoints()).isZero();
        assertThat(partial.durableComplete()).isFalse();
        releaseFirst.countDown();
        assertThat(await(query, started.jobId()).state()).isEqualTo("SUCCEEDED");
        var changed = new NovelQueryService(store, ignored -> {
            throw new AssertionError();
        }, ai, 600, new jp.co.translacat.novel.application.NovelExecutionSettings(5, 2, "BALANCED", "SMALL"));
        assertThat(changed.reader(key, 1).state()).isEqualTo("SOURCE_READY");
        assertThatThrownBy(() -> changed.status(key, 1, started.jobId())).hasMessage("TRANSLATION_POLICY_CHANGED");
        assertThat(store.byId(key, started.jobId(), 1).results()).hasSize(10);
    }

    @Test
    void cancellationStopsQueuedCallsFencesLateResultAndKeepsCompletedData() throws Exception {
        SourceEpisode source = save("猫。".repeat(10));
        FakeAi ai = new FakeAi();
        ai.delayMillis = 400;
        var query = new NovelQueryService(store, ignored -> {
            throw new AssertionError();
        }, ai, 600, new jp.co.translacat.novel.application.NovelExecutionSettings(10, 1, "BALANCED", "SMALL"));
        commands = new NovelCommandService(store, query, ai, 5000);
        var started = commands.start(key, 1, source.revision(), "cancel-queued", false);
        long end = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (ai.calls.get() == 0 && System.nanoTime() < end)
            Thread.sleep(5);
        assertThat(ai.calls.get()).isEqualTo(1);
        assertThatThrownBy(() -> commands.cancel(key, 2, started.jobId())).hasMessage("JOB_NOT_FOUND");
        var cancelled = commands.cancel(key, 1, started.jobId());
        assertThat(cancelled.state()).isEqualTo("CANCELLED");
        Thread.sleep(500);
        assertThat(ai.calls.get()).isEqualTo(1);
        assertThat(query.status(key, 1, started.jobId()).completedSegments()).isZero();

        ai.delayMillis = 0;
        commands.start(key, 1, source.revision(), "resume-cancelled", true);
        var completed = await(query, started.jobId());
        assertThat(completed.state()).isEqualTo("SUCCEEDED");
        assertThat(commands.cancel(key, 1, started.jobId()).state()).isEqualTo("SUCCEEDED");
        assertThat(store.byId(key, started.jobId(), 1).results()).hasSize(10);
    }

    @Test
    void visibleFieldsDoNotWinCancellationBeforeFinalVerificationAndOldRevisionCannotReserve() {
        var source = save("猫。");
        String cache = new TranslationPolicy().cacheKey(key, source, 1, "test-openai");
        var job = store.create(key, source, 1, cache, "final-commit-race");
        var owner = store.claim(cache, false, 10000).orElseThrow();
        store.merge(owner, Map.of(source.segments().getFirst().id(), "고양이"), Map.of(), 1, 1);
        assertThat(store.cancel(key, job.id(), 1, source).state()).isEqualTo("CANCELLED");
        store.finish(owner, source);
        assertThat(store.byId(key, job.id(), 1).results()).containsValue("고양이");
        assertThat(store.byId(key, job.id(), 1).state()).isEqualTo("CANCELLED");
        var pending = store.create(
                key, source, 2, new TranslationPolicy().cacheKey(key, source, 2, "test-openai"), "old-revision");
        var pendingOwner = store.claim(pending.cacheKey(), false, 10000).orElseThrow();
        var next = segmenter.segment(key, "題", List.of("犬。"), null, null);
        store.saveSource(key, next, System.currentTimeMillis() + 1000);
        assertThat(store.reserveCall(pendingOwner)).isFalse();
        assertThat(store.byId(key, pending.id(), 2).providerCalls()).isZero();
    }

    private NovelQueryService query(FakeAi ai) {
        return new NovelQueryService(
                store, ignored -> { throw new AssertionError("Cached source must not refetch"); }, ai, 600);
    }

    @Test
    void minimumContentPolicyNeverCommitsPlaceholderAndDoesNotMutateOldPolicyCache() throws Exception {
        var source = save("鳥が来た。");
        var ai = new FakeAi();
        ai.punctuationOnly = true;
        var baseline = query(ai);
        commands = new NovelCommandService(store, baseline, ai, 5000);
        var old = commands.start(key, 1, source.revision(), "old-policy", false);
        assertThat(await(baseline, old.jobId()).state()).isEqualTo("SUCCEEDED");
        commands.close();
        var settings = new NovelExecutionSettings(
                0, 2, "LEGACY", "CURRENT", "KEYED_V4", "LEGACY_V1", "MINIMUM_LETTER_DIGIT_V2", "SOURCE_RUBY_V1");
        var candidate = new NovelQueryService(
                store, ignored -> { throw new AssertionError("No source refetch"); }, ai, 600, settings);
        commands = new NovelCommandService(store, candidate, ai, 5000);
        var changed = commands.start(key, 1, source.revision(), "new-policy", false);
        var result = await(candidate, changed.jobId());
        assertThat(changed.jobId()).isNotEqualTo(old.jobId());
        assertThat(result.state()).isEqualTo("FAILED");
        assertThat(store.byId(key, changed.jobId(), 1).results()).isEmpty();
        assertThat(store.byId(key, changed.jobId(), 1).errors().values())
                .containsOnly("TRANSLATION_MINIMUM_CONTENT_INVALID");
        assertThat(store.byId(key, changed.jobId(), 1).providerCalls()).isEqualTo(2);
        assertThat(store.byId(key, old.jobId(), 1).results()).containsValue("」");
        assertThat(store.current(key).orElseThrow().source()).isEqualTo(source);
        ai.punctuationOnly = false;
        commands.start(key, 1, source.revision(), "retry-new-policy", true);
        assertThat(await(candidate, changed.jobId()).state()).isEqualTo("SUCCEEDED");
    }

    @Test
    void segmentationOptInCannotImplicitlyReplaceExistingSourcesOrServeTheirCache() {
        var original = save("「先に行く。すぐ戻る」「待っている」");
        var ai = new FakeAi();
        var settings = new NovelExecutionSettings(0, 2, "LEGACY", "CURRENT", "ARRAY_V2", "QUOTE_V2");
        var candidateQuery = new NovelQueryService(store, ignored -> {
            throw new AssertionError("Old source must not be fetched or re-segmented");
        }, ai, 600, settings);
        assertThatThrownBy(() -> candidateQuery.source(key)).hasMessage("SOURCE_SEGMENTATION_POLICY_MISMATCH");
        assertThatThrownBy(() -> candidateQuery.requireCurrentRevision(key, original.revision()))
                .hasMessage("SOURCE_SEGMENTATION_POLICY_MISMATCH");
        assertThatThrownBy(() -> candidateQuery.cacheKey(key, original, 1, "empty-v1"))
                .hasMessage("SOURCE_SEGMENTATION_POLICY_MISMATCH");
        assertThat(store.current(key).orElseThrow().source()).isEqualTo(original);
        assertThat(query(ai).source(key)).isEqualTo(original);
        assertThat(ai.calls.get()).isZero();
    }

    private ReaderSnapshot await(NovelQueryService query, String jobId) throws Exception {
        long end = System.nanoTime() + Duration.ofSeconds(5).toNanos();
        while (System.nanoTime() < end) {
            ReaderSnapshot state = query.status(key, 1, jobId);
            if (!List.of("QUEUED", "RUNNING").contains(state.state())) {
                return state;
            }
            Thread.sleep(10);
        }
        throw new AssertionError("Job failed to reach terminal state");
    }

    private static class FakeAi implements NovelPorts.Ai {
        final AtomicInteger calls = new AtomicInteger();
        final AtomicInteger speechCalls = new AtomicInteger();
        volatile boolean failLast;
        volatile boolean refuse;
        volatile boolean punctuationOnly;
        volatile int delayMillis;
        @Override
        public String model() {
            return "test-openai";
        }
        @Override
        public String speechModel() {
            return "test-speech";
        }
        @Override
        public NovelPorts.Translation translate(
                String traceId, List<SourceEpisode.Segment> items, List<String> context, long remaining) {
            calls.incrementAndGet();
            if (delayMillis > 0) {
                try {
                    Thread.sleep(delayMillis);
                } catch (InterruptedException ignored) {
                }
            }
            if (refuse) {
                throw new NovelProblem("PROVIDER_REFUSAL", 502);
            }
            if (failLast && items.getLast().order() >= 4) {
                throw new NovelProblem("PROVIDER_UNAVAILABLE", 503, true, 0);
            }
            Map<String, String> results = new HashMap<>();
            items.forEach(item -> results.put(item.id(), punctuationOnly ? "」" : "번역 " + item.order()));
            return new NovelPorts.Translation(results, "openai", model(), 10, 10);
        }
        @Override
        public NovelPorts.Speech synthesize(String id, String text, String language, long remaining) {
            speechCalls.incrementAndGet();
            try {
                Thread.sleep(80);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
            }
            return new NovelPorts.Speech("test", "audio/wav", 1.0, "openai", speechModel());
        }
    }
}
