package jp.co.translacat.novel;

import jp.co.translacat.novel.domain.*;
import org.junit.jupiter.api.Test;
import java.util.List;
import java.util.stream.IntStream;
import static org.assertj.core.api.Assertions.*;

class TranslationPlannerTest {
    private final EpisodeKey key = new EpisodeKey("syosyetu", "n123aa", "1");
    private final TranslationPlanner planner = new TranslationPlanner();

    // 청크 수와 동시 실행 수를 독립적으로 바꾸고 요청한 각 세그먼트가 원래 순서에서 한 번만 나타나는지 확인한다.
    @Test
    void requestedChunksAndConcurrencyAreIndependentAndEveryTargetOccursExactlyOnce() {
        var source = source(IntStream.range(0, 180).mapToObj(i -> "番号" + i + "の猫が歩いた。犬も歩いた。").toList());
        var ids = source.segments().stream().map(SourceEpisode.Segment::id).toList();

        // 같은 원문으로 유효한 요청값 조합을 검사해 입력 차이가 실제 청크 수에 영향을 주지 않게 한다.
        for (int n : new int[] {1, 2, 3, 5, 8, 10, 16}) {
            for (int c : new int[] {1, 2, 4, 5, 6, 8, 10}) {
                if (c > n)
                    continue;
                var plan = planner.plan(source, options(n, c, "BALANCED", "SMALL", 32768));
                assertThat(plan.requestedN()).isEqualTo(n);
                assertThat(plan.actualN()).isEqualTo(n);
                assertThat(plan.effectiveC()).isEqualTo(c);
                assertThat(plan.chunks()
                                   .stream()
                                   .flatMap(chunk -> chunk.targets().stream())
                                   .map(SourceEpisode.Segment::id))
                        .containsExactlyElementsOf(ids);
                assertThat(plan.chunks()).allSatisfy(chunk -> assertThat(chunk.targets()).isNotEmpty());
            }
        }
    }

    // 출력 한도와 부족한 대상 수가 각각 실제 청크 수를 바꾸되 원문은 자르지 않는지 확인한다.
    @Test
    void outputSafetyAndTooFewSentencesReportActualPlanWithoutTruncatingOrEmptyChunks() {
        var source = source(List.of("猫".repeat(1000) + "。", "犬".repeat(1000) + "。", "鳥。"));
        var bounded = planner.plan(source, options(1, 10, "BALANCED", "SMALL", 4096));
        assertThat(bounded.actualN()).isGreaterThan(1);
        assertThat(bounded.adjustmentReasons()).contains("OUTPUT_TOKEN_SAFETY");
        assertThat(bounded.effectiveC()).isEqualTo(Math.min(10, bounded.actualN()));

        // 동일 원문에 출력 여유를 준 다음 청크 수를 올려, 이번 조정은 대상 부족 때문인지 구분한다.
        var few = planner.plan(source, options(10, 10, "BALANCED", "SMALL", 32768));
        assertThat(few.actualN()).isEqualTo(3);
        assertThat(few.adjustmentReasons()).contains("FEWER_TARGET_SEGMENTS");
        assertThat(bounded.chunks().stream().flatMap(c -> c.targets().stream()).map(SourceEpisode.Segment::plainJa))
                .containsExactlyElementsOf(source.segments().stream().map(SourceEpisode.Segment::plainJa).toList());
    }

    // 문단 단위 계획을 선택하고 각 청크의 문맥 ID가 그 청크의 번역 대상으로 들어가지 않는지 확인한다.
    @Test
    void semanticBoundariesPreferWholeParagraphsAndContextNeverBecomesTarget() {
        var source =
                source(List.of("「猫がいる。」「本当だ。」", "二人は歩いた。橋を渡った。", "雨が降った。傘を開いた。"));
        var plan = planner.plan(source, options(3, 2, "SEMANTIC", "WIDE", 32768));
        assertThat(plan.chunks()).hasSize(3);
        // 청크가 문단 순서로 묶인 뒤에만, 같은 청크의 문맥과 대상이 분리돼 있는지 확인한다.
        assertThat(plan.chunks()).allSatisfy(chunk -> {
            assertThat(chunk.targets().stream().map(SourceEpisode.Segment::paragraphId).distinct()).hasSize(1);
            assertThat(chunk.context().stream().map(SourceEpisode.Segment::id))
                    .doesNotContainAnyElementsOf(chunk.targets().stream().map(SourceEpisode.Segment::id).toList());
        });
    }

    // 전략·문맥·동시 실행 옵션이 실행 지문을 구별하고 세그먼트 ID는 원문을 따르는지 확인한다.
    @Test
    void policyIdentityIncludesAllExplicitPlanAndExecutionChoicesButCanonicalIdsStayFixed() {
        var source = source(List.of("同じ文。同じ文。同じ文。"));
        var small = options(2, 1, "BALANCED", "SMALL", 32768);
        assertThat(small.fingerprint()).isNotEqualTo(options(2, 2, "BALANCED", "SMALL", 32768).fingerprint());
        assertThat(small.fingerprint()).isNotEqualTo(options(2, 1, "BALANCED", "WIDE", 32768).fingerprint());
        assertThat(small.fingerprint()).isNotEqualTo(options(2, 1, "SEMANTIC", "SMALL", 32768).fingerprint());

        // 실행 옵션을 바꾸면 지문이 달라져도 원문 ID를 새로 만들지는 않는지 확인한다.
        assertThat(planner.plan(source, small)
                           .chunks()
                           .stream()
                           .flatMap(c -> c.targets().stream())
                           .map(SourceEpisode.Segment::id))
                .containsExactlyElementsOf(source.segments().stream().map(SourceEpisode.Segment::id).toList());
    }

    // 테스트 문단을 같은 회차 키로 분할해 계획 옵션만 달라지도록 한다.
    private SourceEpisode source(List<String> paragraphs) {
        return new SentenceSegmenter().segment(key, "題", paragraphs, null, null);
    }

    // 해당 테스트의 요청값을 실제 옵션으로 만들되 프로필은 같은 식별자를 사용한다.
    private TranslationOptions options(int n, int c, String strategy, String context, int output) {
        return new TranslationOptions(n, c, TranslationOptions.Strategy.valueOf(strategy),
                TranslationOptions.Context.valueOf(context), output, "profile-test");
    }
}
