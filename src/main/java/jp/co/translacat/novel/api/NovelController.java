package jp.co.translacat.novel.api;

import jp.co.translacat.novel.application.NovelAudioService;
import jp.co.translacat.novel.application.NovelFacade;
import jp.co.translacat.novel.application.ReaderSnapshot;
import jp.co.translacat.novel.application.NovelRepository;
import jp.co.translacat.novel.domain.EpisodeKey;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/internal/v1/novel/{platform}/{novel}/episodes/{episode}")
public class NovelController {
    private final NovelFacade facade;

    public NovelController(NovelFacade facade) {
        this.facade = facade;
    }
    public record TranslationStart(String revision, String idempotencyKey, boolean retryFailed) {}
    public record RepairRequest(String revision, String idempotencyKey, String segmentId) {}
    public record AudioRequest(String revision, String segmentId, String language, Integer partIndex) {}
    public record GlossaryRequest(String expectedVersion, java.util.Map<String, String> terms) {}

    @GetMapping("/reader")
    public ReaderSnapshot reader(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestAttribute("novel.actorId") long actor) {
        return facade.reader(new EpisodeKey(platform, novel, episode), actor).observed();
    }

    @PostMapping("/translations")
    public ReaderSnapshot start(@PathVariable String platform, @PathVariable String novel, @PathVariable String episode,
            @RequestAttribute("novel.actorId") long actor, @RequestBody TranslationStart request) {
        return facade
                .start(new EpisodeKey(platform, novel, episode), actor, request.revision(), request.idempotencyKey(),
                        request.retryFailed())
                .observed();
    }

    @GetMapping("/translations/{jobId}")
    public ReaderSnapshot status(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @PathVariable String jobId, @RequestAttribute("novel.actorId") long actor) {
        return facade.status(new EpisodeKey(platform, novel, episode), actor, jobId).observed();
    }

    @PostMapping("/translations/{jobId}/repair")
    public ReaderSnapshot repair(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @PathVariable String jobId, @RequestAttribute("novel.actorId") long actor,
            @RequestBody RepairRequest request) {
        return facade
                .repair(new EpisodeKey(platform, novel, episode), actor, jobId, request.revision(),
                        request.idempotencyKey(), request.segmentId())
                .observed();
    }

    @PostMapping("/audio")
    public NovelAudioService.Audio audio(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestAttribute("novel.actorId") long actor,
            @RequestBody AudioRequest request) {
        return facade.audio(new EpisodeKey(platform, novel, episode), actor, request.revision(), request.segmentId(),
                request.language(), request.partIndex() == null ? 0 : request.partIndex());
    }

    @PostMapping("/translations/{jobId}/cancel")
    public ReaderSnapshot cancel(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @PathVariable String jobId, @RequestAttribute("novel.actorId") long actor) {
        return facade.cancel(new EpisodeKey(platform, novel, episode), actor, jobId).observed();
    }

    @GetMapping("/glossary")
    public NovelRepository.Glossary glossary(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestAttribute("novel.actorId") long actor) {
        return facade.glossary(new EpisodeKey(platform, novel, episode), actor);
    }

    @PostMapping("/glossary")
    public NovelRepository.Glossary glossary(@PathVariable String platform, @PathVariable String novel,
            @PathVariable String episode, @RequestAttribute("novel.actorId") long actor,
            @RequestBody GlossaryRequest request) {
        return facade.glossary(
                new EpisodeKey(platform, novel, episode), actor, request.expectedVersion(), request.terms());
    }
}
