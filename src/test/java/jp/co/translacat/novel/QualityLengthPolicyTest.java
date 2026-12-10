package jp.co.translacat.novel;

import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.application.*;
import jp.co.translacat.novel.domain.*;
import jp.co.translacat.novel.infrastructure.persistence.NovelStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.context.annotation.AnnotationConfigApplicationContext;
import org.springframework.core.io.ClassPathResource;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.springframework.jdbc.datasource.init.ResourceDatabasePopulator;
import org.springframework.test.context.support.TestPropertySourceUtils;

import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Collectors;
import java.nio.file.Path;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.*;
import static org.mockito.Mockito.mock;

class QualityLengthPolicyTest {
    @TempDir Path temporary;
    private static final String IDENTITY = "gpt-6.1-sol|sol-6.1-low-v1|2026-10-04.1|low|32768|default";
    private final EpisodeKey key = new EpisodeKey("syosyetu", "n2604qf", "1");

    // 표준 Spring 환경에서 고정 계획과 길이로 선택하는 계획의 설정을 읽는다. 모델이나 실제 공급자 환경은 사용하지 않는다.
    private NovelExecutionSettings settings(String mode) {
        try (var context = new AnnotationConfigApplicationContext()) {
            TestPropertySourceUtils.addInlinedPropertiesToEnvironment(context,
                    "novel.translation.length-policy=" + mode,
                    "novel.translation.requested-chunks=8", "novel.translation.concurrency=8",
                    "novel.translation.planner=SEMANTIC", "novel.translation.context=CONTIGUOUS_WIDE_V2",
                    "novel.translation.response-shape=KEYED_V4", "novel.source.segmentation=LEGACY_V1",
                    "novel.translation.validation-policy=MINIMUM_LETTER_DIGIT_V2",
                    "novel.translation.annotation-policy=SOURCE_RUBY_V1");
            context.register(NovelExecutionSettings.class);
            context.refresh();
            return context.getBean(NovelExecutionSettings.class);
        }
    }

    private SourceEpisode source(String text) {
        return new SentenceSegmenter().segment(key, "題", List.of(text), null, null);
    }

    // 요청한 N과 C 값이 같아도 길이 정책의 결정 규칙을 캐시 키에서 구분해야 한다.
    @Test
    void selectedPolicyCannotReuseIdenticalFixedNcCache() {
        // 준비: 같은 N/C라도 길이 선택 규칙은 별도 정책 identity여야 한다.
        var ai = new StubAi();
        var store = mock(NovelRepository.class);
        var fixed = new NovelQueryService(store, unused -> { throw new AssertionError(); }, ai, 600, settings("FIXED"));
        var selected = new NovelQueryService(store, unused -> { throw new AssertionError(); }, ai, 600, settings("QUALITY_LENGTH_V1"));
        var source = source("猫が歩いた。".repeat(200));

        // 검증: 규칙 없는 과거 캐시를 새 길이 정책 결과로 간주하지 않는다.
        assertThat(selected.cacheKey(key, source, 1, "empty-v1"))
                .isNotEqualTo(fixed.cacheKey(key, source, 1, "empty-v1"));
    }

    // 실제 시작 경로에서는 짧은 원문의 N2·C2를 캐시와 리스 전에 정하고, reader·상태·중복 시작에서 같은 결과를 읽는다.
    @Test
    void realCommandResolvesShortSourceBeforeCacheAndLease() throws Exception {
        // 준비: 설정의 고정 N8 값보다 회차 길이 정책 N2가 우선한다.
        var datasource = new DriverManagerDataSource("jdbc:h2:mem:" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1", "sa", "");
        new ResourceDatabasePopulator(new ClassPathResource("schema.sql")).execute(datasource);
        var store = new NovelStore(new JdbcTemplate(datasource), new DataSourceTransactionManager(datasource), new ObjectMapper());
        var source = source("猫が歩いた。".repeat(20));
        store.saveSource(key, source, System.currentTimeMillis());
        var ai = new StubAi();
        var query = new NovelQueryService(store, unused -> { throw new AssertionError(); }, ai, 600, settings("QUALITY_LENGTH_V1"));
        var command = new NovelCommandService(store, query, ai, 300000);
        try {
            // 실행: 실제 command/store 경로이며 AI는 무과금 stub이다.
            var initial = command.start(key, 1, source.revision(), "short", false);
            var done = await(query, initial.jobId());

            // 검증: reader/status/중복 시작은 같은 정책 cache와 완료 결과를 공유한다.
            assertThat(done.state()).isEqualTo("SUCCEEDED");
            assertThat(done.execution()).containsEntry("requestedN", 2).containsEntry("requestedC", 2);
            assertThat(done.execution()).containsEntry("lengthPolicy", "QUALITY_LENGTH_V1")
                    .containsEntry("lengthBand", "UP_TO_1000").containsEntry("globalConcurrencyLimit", 10)
                    .containsEntry("executionDeadlineMs", 300000);
            assertThat(ai.calls.get()).isEqualTo(2);
            assertThat(command.start(key, 1, source.revision(), "duplicate", false).jobId()).isEqualTo(initial.jobId());
            assertThat(query.reader(key, 1).jobId()).isEqualTo(initial.jobId());
            assertThat(ai.calls.get()).isEqualTo(2);
            var old = new NovelQueryService(store, unused -> { throw new AssertionError(); }, ai, 600, settings("FIXED"));
            assertThat(old.reader(key, 1).state()).isEqualTo("SOURCE_READY");
            assertThatThrownBy(() -> old.status(key, 1, initial.jobId())).hasMessage("TRANSLATION_POLICY_CHANGED");
            assertThat(store.byId(key, initial.jobId(), 1).results()).hasSize(20);
            assertThat(query.cacheKey(key, source, 2, "empty-v1")).isNotEqualTo(query.cacheKey(key, source, 1, "empty-v1"));
        } finally { command.close(); }
    }

    // 999·1000·1001 코드 포인트 경계에서 규칙을 적용하되 리비전과 실제 계획의 지문을 일치시킨다.
    @Test
    void exactBoundaryUsesEligibleCodePointsAndPreservesSource() {
        var options = settings("QUALITY_LENGTH_V1").options(IDENTITY, 32768);
        for (int size : List.of(999, 1000, 1001)) {
            var original = source("猫".repeat(size));
            var selected = TranslationLengthPolicy.resolve(original, options);
            assertThat(selected.sourceCodePoints()).isEqualTo(size);
            assertThat(selected.options().requestedChunks()).isEqualTo(size <= 1000 ? 2 : 8);
            assertThat(selected.options().requestedConcurrency()).isEqualTo(size <= 1000 ? 2 : 8);
            assertThat(selected.sourceRevision()).isEqualTo(original.revision());
            assertThat(new TranslationPlanner().plan(original, options).policyFingerprint()).isEqualTo(selected.options().fingerprint());
        }
    }

    // 본문의 보조 평면 문자와 공백을 정해진 방식으로 세고, 별도 루비 읽기에서 코드 포인트나 원문 ID를 더하지 않는다.
    @Test
    void supplementaryWhitespaceAndRubyDoNotChangeCountingOrCanonicalIds() {
        // 앞뒤 공백은 비어 있지 않은 단위 안에서는 세고 루비 독음은 본문량에 더하지 않는다.
        var original = new SentenceSegmenter().segment(key, "題", List.of(" " + "😀".repeat(998) + " ", "\uFEFF\t\u3000"), null, null);
        var options = settings("QUALITY_LENGTH_V1").options(IDENTITY, 32768);
        var selected = TranslationLengthPolicy.resolve(original, options);
        assertThat(selected.sourceCodePoints()).isEqualTo(1000);
        assertThat(selected.options().requestedChunks()).isEqualTo(2);
        assertThat(ReaderSnapshot.of(key, original, null).progress().sourceCodePoints()).isEqualTo(1000);
        var ruby = new SentenceSegmenter().segment(key, "題", List.of("奏が来た。"), null, null,
                List.of(List.of(new SourceEpisode.RubyToken(0, 1, "奏", "かなで"))));
        var before = ruby.segments();
        assertThat(TranslationLengthPolicy.resolve(ruby, options).sourceCodePoints()).isEqualTo(5);
        new TranslationPlanner().plan(ruby, options);
        assertThat(ruby.segments()).isEqualTo(before);
    }

    // 빈 회차와 단일 대상 회차에서 요청한 병렬도·청크 수를 실제 실행 수와 따로 보존한다.
    @Test
    void requestedAndActualCountsStaySeparateForBlankAndSingleTarget() {
        var options = settings("QUALITY_LENGTH_V1").options(IDENTITY, 32768);
        // 공백 문자는 번역 대상에서 제외하지만 정책으로 결정한 요청 청크 수는 응답에서 추적할 수 있어야 한다.
        var empty = new TranslationPlanner().plan(source("\uFEFF\t\u3000"), options);
        assertThat(empty.requestedN()).isEqualTo(2);
        assertThat(empty.actualN()).isZero();
        assertThat(empty.effectiveC()).isZero();
        var single = new TranslationPlanner().plan(source("猫".repeat(1001)), options);
        assertThat(single.requestedN()).isEqualTo(8);
        assertThat(single.requestedC()).isEqualTo(8);
        assertThat(single.actualN()).isEqualTo(1);
        assertThat(single.effectiveC()).isEqualTo(1);
        assertThat(single.adjustmentReasons()).contains("FEWER_TARGET_SEGMENTS");
    }

    // 호환되지 않는 모델 프로필·출력 예산·문맥 정책을 외부 공급자 호출 전에 거절한다.
    @Test
    void incompatibleProfileOrTechnicalPolicyFailsBeforeProviderDispatch() {
        var configured = settings("QUALITY_LENGTH_V1");
        var source = source("猫。");
        assertThatThrownBy(() -> TranslationLengthPolicy.resolve(source, configured.options("other-profile", 32768)))
                .hasMessage("LENGTH_POLICY_CONFIGURATION_MISMATCH");
        assertThatThrownBy(() -> TranslationLengthPolicy.resolve(source, configured.options(IDENTITY, 8192)))
                .hasMessage("LENGTH_POLICY_CONFIGURATION_MISMATCH");
        var wrongContext = new TranslationOptions(8, 8, TranslationOptions.Strategy.SEMANTIC, TranslationOptions.Context.WIDE,
                32768, IDENTITY, TranslationOptions.ResponseShape.KEYED_V4, SentenceSegmenter.Policy.LEGACY_V1,
                TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2, TranslationOptions.AnnotationPolicy.SOURCE_RUBY_V1,
                TranslationOptions.LengthPolicy.QUALITY_LENGTH_V1);
        assertThatThrownBy(() -> TranslationLengthPolicy.resolve(source, wrongContext)).hasMessage("LENGTH_POLICY_CONFIGURATION_MISMATCH");
    }

    // 전역 실행 수나 기한이 후보 정책의 조건을 어긋나면 작업 생성과 호출을 모두 하지 않는다.
    @Test
    void selectedExecutionLimitsRejectBeforeCreatingJobOrCallingAi() {
        // 준비: 잘못된 deadline/global C를 후보 이름으로 숨기지 않는다.
        var store = mock(NovelRepository.class);
        var source = source("猫。");
        org.mockito.Mockito.when(store.current(key)).thenReturn(java.util.Optional.of(new NovelRepository.StoredSource(source, System.currentTimeMillis())));
        org.mockito.Mockito.when(store.glossary(key, 1)).thenReturn(new NovelRepository.Glossary("empty-v1", Map.of()));
        var ai = new StubAi();
        var query = new NovelQueryService(store, unused -> { throw new AssertionError(); }, ai, 600, settings("QUALITY_LENGTH_V1"));
        var scheduler = new FairAiScheduler(9, 16);
        var wrongGlobal = new NovelCommandService(store, query, ai, 300000, scheduler);
        var wrongDeadline = new NovelCommandService(store, query, ai, 5000);
        try {
            assertThatThrownBy(() -> wrongGlobal.start(key, 1, source.revision(), "limit", false))
                    .hasMessage("LENGTH_POLICY_EXECUTION_LIMIT_MISMATCH");
            assertThatThrownBy(() -> wrongDeadline.start(key, 1, source.revision(), "limit", false))
                    .hasMessage("LENGTH_POLICY_EXECUTION_LIMIT_MISMATCH");
            assertThat(ai.calls.get()).isZero();
            org.mockito.Mockito.verify(store, org.mockito.Mockito.never()).create(org.mockito.ArgumentMatchers.any(),
                    org.mockito.ArgumentMatchers.any(), org.mockito.ArgumentMatchers.anyLong(), org.mockito.ArgumentMatchers.anyString(),
                    org.mockito.ArgumentMatchers.anyString());
        } finally { wrongGlobal.close(); wrongDeadline.close(); scheduler.close(); }
    }

    // 기존 JSON이 길이 정책 필드를 생략해도 고정 정책으로 읽고 동일한 과거 지문을 사용한다.
    @Test
    void fixedPolicyFingerprintAndLegacyJsonRemainCompatible() throws Exception {
        var fixed = settings("FIXED").options(IDENTITY, 32768);
        assertThat(fixed.fingerprint()).isEqualTo("0b8b8e3358008a04eacdced929413a8f0b3cf313bbe3af358a12727a893f2909");
        var json = new ObjectMapper();
        var tree = (com.fasterxml.jackson.databind.node.ObjectNode) json.valueToTree(fixed);

        // 과거 저장 형식에 없었던 필드만 지우고 역직렬화해 기본값의 호환성을 확인한다.
        tree.remove("lengthPolicy");
        var restored = json.treeToValue(tree, TranslationOptions.class);
        assertThat(restored).isEqualTo(fixed);
        var original = source("猫。".repeat(600));
        assertThat(TranslationLengthPolicy.resolve(original, fixed).options()).isSameAs(fixed);
        assertThat(TranslationLengthPolicy.resolve(original, settings("QUALITY_LENGTH_V1").options(IDENTITY, 32768))
                .options().fingerprint()).isNotEqualTo(fixed.fingerprint());
    }

    // 오프라인 계획 도구의 선택 옵션과 직렬화 입력이 실제 번역 경로에서 구성한 요청과 일치하도록 확인한다.
    @Test
    void bridgeResolvesSameOptionsAndPreparedWireAsRuntime() throws Exception {
        var json = new ObjectMapper();
        var options = settings("QUALITY_LENGTH_V1").options(IDENTITY, 32768);
        var text = "猫が歩いた。".repeat(20);
        var source = source(text);
        var input = temporary.resolve("in.json");
        var output = temporary.resolve("out.jsonl");
        json.writeValue(input.toFile(), Map.of("cases", List.of(Map.of("id", "short", "platform", key.platform(),
                "novel", key.novel(), "episode", key.episode(), "title", "題", "paragraphs", List.of(text),
                "glossary", Map.of(), "options", options))));
        jp.co.translacat.novel.infrastructure.ai.PlanBenchmarkBridge.main(new String[]{input.toString(), output.toString()});
        var bridge = json.readTree(Files.readString(output));
        var selected = TranslationLengthPolicy.resolve(source, options);
        assertThat(json.treeToValue(bridge.get("options"), TranslationOptions.class)).isEqualTo(selected.options());
        assertThat(bridge.get("requestedN").asInt()).isEqualTo(2);
        assertThat(bridge.get("source")).isEqualTo(json.valueToTree(source));
        var plan = new TranslationPlanner().planResolved(source, selected, false);
        assertThat(bridge.get("policyFingerprint").asText()).isEqualTo(plan.policyFingerprint());
        var chunk = plan.chunks().getFirst();
        var prepared = new jp.co.translacat.novel.infrastructure.ai.TranslationRequestFactory().prepare(chunk.targets(),
                chunk.context().stream().map(SourceEpisode.Segment::plainJa).toList(), Map.of(),
                selected.options().responseShape(), selected.options().annotationPolicy());
        assertThat(bridge.get("chunks").get(0).get("data")).isEqualTo(json.valueToTree(prepared.data()));
        assertThat(bridge.get("chunks").get(0).get("instructions").asText()).isEqualTo(prepared.instructions());
    }

    // 격리된 테스트 작업에서 대기·실행 중이 아닌 상태가 나올 때까지 최대 5초만 조회한다.
    private ReaderSnapshot await(NovelQueryService query, String id) throws Exception {
        long end = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < end) {
            var snapshot = query.status(key, 1, id);
            if (!List.of("QUEUED", "RUNNING").contains(snapshot.state())) return snapshot;
            Thread.sleep(5);
        }
        throw new AssertionError("Timed out waiting for local stub job");
    }

    private static final class StubAi implements NovelPorts.Ai {
        final AtomicInteger calls = new AtomicInteger();
        public String model() { return "gpt-6.1-sol"; }
        public String speechModel() { return "stub-speech"; }
        public String executionIdentity() { return IDENTITY; }
        public int maxOutputTokens() { return 32768; }
        public NovelPorts.Translation translate(String id, List<SourceEpisode.Segment> items, List<String> context, long remaining) {
            calls.incrementAndGet();
            return new NovelPorts.Translation(items.stream().collect(Collectors.toMap(SourceEpisode.Segment::id,
                    item -> "번역 " + item.order())), "openai", model(), 1, 1);
        }
        public NovelPorts.Speech synthesize(String id, String text, String language, long remaining) { throw new AssertionError(); }
    }
}
