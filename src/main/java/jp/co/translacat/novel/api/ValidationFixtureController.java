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

    public ValidationFixtureController(NovelStore store, @Value("${spring.datasource.url}") String url,
            jp.co.translacat.novel.application.NovelExecutionSettings settings) {
        if (!url.startsWith("jdbc:h2:")) {
            throw new IllegalArgumentException("VALIDATION_REQUIRES_ISOLATED_H2");
        }
        this.store = store;
        this.settings = settings;
    }

    public record Fixture(String title, List<String> paragraphs) {}

    @PostMapping("/internal/v1/novel/{platform}/{novel}/episodes/{episode}/fixture")
    public SourceEpisode fixture(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestBody Fixture fixture) {
        EpisodeKey key = new EpisodeKey(platform, novel, episode);
        SourceEpisode source = settings.segmenter().segment(key, fixture.title(), fixture.paragraphs(), null, null);
        store.current(key).ifPresent(existing -> {
            if (!existing.source().segmentationVersion().equals(source.segmentationVersion())) {
                throw new jp.co.translacat.novel.domain.NovelProblem("SOURCE_SEGMENTATION_POLICY_MISMATCH", 409);
            }
        });
        return store.saveSource(key, source, System.currentTimeMillis());
    }
}
