package jp.co.translacat.novel.api;

import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.SentenceSegmenter;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.infrastructure.persistence.NovelStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.*;

import java.util.List;

/** 자체 작성 corpus만 격리 H2에 준비하는 로컬 검증 전용 경계. */
@Profile("local-validation")
@RestController
public class ValidationFixtureController {
    private final NovelStore store;
    private final jp.co.translacat.novel.application.NovelExecutionSettings settings;

    /** 로컬 검증 프로필의 저장소를 구성한다. H2가 아닌 JDBC URL에서는 이 컨트롤러를 시작하지 않는다. */
    public ValidationFixtureController(NovelStore store, @Value("${spring.datasource.url}") String url,
            jp.co.translacat.novel.application.NovelExecutionSettings settings) {
        if (!url.startsWith("jdbc:h2:")) {
            throw new IllegalArgumentException("VALIDATION_REQUIRES_ISOLATED_H2");
        }
        this.store = store;
        this.settings = settings;
    }

    public record Fixture(String title, List<String> paragraphs) {}

    /**
     * 표시된 회차에 대해 합성 원문을 현재 정책으로 분할하고 테스트 저장소에 기록한다.
     * 이전 원문이 다른 분할 정책을 사용했다면 409를 반환해 서로 다른 세그먼트 체계가 섞이지 않게 한다.
     */
    @PostMapping("/internal/v1/novel/{platform}/{novel}/episodes/{episode}/fixture")
    public SourceEpisode fixture(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestBody Fixture fixture) {
        EpisodeKey key = new EpisodeKey(platform, novel, episode);
        SourceEpisode source = settings.segmenter().segment(key, fixture.title(), fixture.paragraphs(), null, null);

        // 저장 전에 기존 원문의 정책을 확인한다. 같은 회차라도 다른 정책으로 계산한 분할 결과는 적용하지 않는다.
        store.current(key).ifPresent(existing -> {
            if (!existing.source().segmentationVersion().equals(source.segmentationVersion())) {
                throw new jp.co.translacat.novel.domain.NovelProblem("SOURCE_SEGMENTATION_POLICY_MISMATCH", 409);
            }
        });
        return store.saveSource(key, source, System.currentTimeMillis());
    }
}
