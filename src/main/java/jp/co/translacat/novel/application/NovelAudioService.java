package jp.co.translacat.novel.application;

import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SentenceSegmenter;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.domain.TranslationPolicy;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Semaphore;

@Service
public class NovelAudioService {
    public static final String POLICY_VERSION = "pronunciation-plain-v1-marin-normal";
    private final NovelRepository store;
    private final NovelQueryService query;
    private final NovelPorts.Ai ai;
    private final FairAiScheduler scheduler;
    private final Semaphore slots = new Semaphore(2);
    private final ConcurrentHashMap<String, CompletableFuture<NovelPorts.Speech>> pending = new ConcurrentHashMap<>();
    private final LinkedHashMap<String, CachedAudio> cache = new LinkedHashMap<>(16, 0.75f, true);
    private long cacheBytes;

    /** 별도 스케줄러가 없는 호출에 기본 실행 슬롯과 대기 한도를 제공한다. */
    public NovelAudioService(NovelRepository store, NovelQueryService query, NovelPorts.Ai ai) {
        this(store, query, ai, new FairAiScheduler(10, 256));
    }

    /** 서비스에서 공유하는 AI 스케줄러와 저장·조회 포트로 음성 서비스를 구성한다. */
    @org.springframework.beans.factory.annotation.Autowired
    public NovelAudioService(
            NovelRepository store, NovelQueryService query, NovelPorts.Ai ai, FairAiScheduler scheduler) {
        this.store = store;
        this.query = query;
        this.ai = ai;
        this.scheduler = scheduler;
    }

    public record Audio(String revision, String segmentId, String language, int partIndex, int partCount,
            String audioBase64, String contentType, Double durationSeconds, String provider, String model,
            String audioPolicyVersion, String traceId, String cacheDisposition, Map<String, Object> timings) {}
    private record Obtained(NovelPorts.Speech speech, String disposition) {}
    private record CachedAudio(NovelPorts.Speech speech, long expiresAt, int bytes) {}

    /**
     * 현재 원문 버전과 세그먼트의 일본어 원문 또는 이용자별 한국어 번역에서 지정한 음성 조각을 반환한다.
     * 번역이 준비되지 않았으면 409, 언어·조각 번호가 유효하지 않으면 400, 즉시 실행할 수 없으면 재시도 가능한 429를 전달한다.
     * 음원은 버전·이용자·발음 정책과 모델을 포함한 키로 재사용한다.
     */
    public Audio synthesize(
            EpisodeKey key, long actorId, String revision, String segmentId, String language, int partIndex) {
        long started = System.nanoTime();
        String traceId = RequestTrace.idOrNew();
        // 캐시에 접근하기 전에 현재 버전을 확인하고 이용자별 번역 계약을 적용할 세그먼트를 찾는다.
        SourceEpisode source = query.requireCurrentRevision(key, revision);
        SourceEpisode.Segment segment = source.segments()
                                                .stream()
                                                .filter(item -> item.id().equals(segmentId))
                                                .findFirst()
                                                .orElseThrow(() -> new NovelProblem("SEGMENT_NOT_FOUND", 404));
        String text = switch (language == null ? "" : language) {
            case "ja" -> segment.plainJa();
            case "ko" ->
                store.byCache(query.cacheKey(key, source, actorId, store.glossary(key, actorId).version()))
                        .map(job -> job.results().get(segmentId))
                        .orElseThrow(() -> new NovelProblem("TRANSLATION_NOT_READY", 409));
            default -> throw new NovelProblem("AUDIO_LANGUAGE_INVALID", 400);
        };

        // 언어별 원문이 확정돼야 조각의 범위와 음성 캐시 키를 계산할 수 있다.
        List<String> parts = speechParts(text);
        if (partIndex < 0 || partIndex >= parts.size()) {
            throw new NovelProblem("AUDIO_PART_INVALID", 400);
        }

        // 범위/권한을 먼저 확인하고, 원문+발음 정책+음성 모델까지 구분한 캐시만 사용한다.
        String identity =
                SentenceSegmenter.hash(String.join("|", key.value(), revision, segmentId, Long.toString(actorId),
                        language, ai.speechModel(), "marin", "NORMAL", "pronunciation-plain-v1", parts.get(partIndex)));
        Obtained obtained = getOrCreate(identity, parts.get(partIndex), language, traceId);
        NovelPorts.Speech speech = obtained.speech();

        // 이번 요청이 직접 합성했을 때만 공급자 계측을 사용해 캐시 응답에 지난 실행 시간을 섞지 않는다.
        Map<String, Object> timings = new LinkedHashMap<>();
        if (obtained.disposition().equals("MISS"))
            timings.putAll(speech.timings());
        timings.put("requestMs", RequestTrace.elapsed(started));
        timings.put("providerTtftMs", null);
        return new Audio(revision, segmentId, language, partIndex, parts.size(), speech.audioBase64(),
                speech.contentType(), speech.durationSeconds(), speech.provider(), speech.model(),
                POLICY_VERSION + "|" + ai.speechModel(), traceId, obtained.disposition(), timings);
    }

    /**
     * 음성 입력을 유니코드 코드 포인트 사이에서만 잘라 UTF-8 1,200바이트 이내의 조각으로 돌려준다.
     * 비어 있거나 12,000 UTF-16 코드 단위를 넘으면 422, 32조각을 초과하면 413이다.
     */
    public static List<String> speechParts(String text) {
        if (text == null
                || jp.co.translacat.novel.domain.SourceText.isBlank(text)
                || text.length() > 12_000) {
            throw new NovelProblem("AUDIO_TEXT_INVALID", 422);
        }

        List<String> parts = new ArrayList<>();
        int start = 0;
        int bytes = 0;
        for (int offset = 0; offset < text.length();) {
            int cp = text.codePointAt(offset);
            int size = new String(Character.toChars(cp)).getBytes(StandardCharsets.UTF_8).length;
            // AI speech 경계의 text+instruction 2000 byte 상한에 충분한 여유를 둔다.
            if (bytes + size > 1200) {
                parts.add(text.substring(start, offset));
                start = offset;
                bytes = 0;
            }
            bytes += size;
            offset += Character.charCount(cp);
        }

        // 루프가 마지막 경계 뒤의 텍스트를 남기므로 마지막 조각을 담은 뒤 전체 조각 수를 확인한다.
        parts.add(text.substring(start));
        if (parts.size() > 32) {
            throw new NovelProblem("AUDIO_PART_LIMIT", 413);
        }
        return parts;
    }

    // 음원을 그대로 반환하거나 같은 키의 진행 중 작업에 합류한다. 일을 맡은 요청만 실제 합성과 최종 응답 정리를 수행한다.
    private Obtained getOrCreate(String key, String text, String language, String traceId) {
        synchronized (cache) {
            evict();
            CachedAudio existing = cache.get(key);
            if (existing != null) {
                return new Obtained(existing.speech(), "HIT");
            }
        }

        // 완료된 캐시를 우선하고, 아직 없으면 동일 키의 작업 소유권을 한 호출자에게만 부여한다.
        CompletableFuture<NovelPorts.Speech> future = new CompletableFuture<>();
        CompletableFuture<NovelPorts.Speech> other = pending.putIfAbsent(key, future);
        if (other != null) {
            try {
                return new Obtained(other.get(31, java.util.concurrent.TimeUnit.SECONDS), "COALESCED");
            } catch (java.util.concurrent.ExecutionException exception) {
                if (exception.getCause() instanceof NovelProblem problem) {
                    throw problem;
                }
                throw new NovelProblem("AUDIO_GENERATION_FAILED", 502);
            } catch (InterruptedException exception) {
                Thread.currentThread().interrupt();
                throw new NovelProblem("AUDIO_INTERRUPTED", 503);
            } catch (java.util.concurrent.TimeoutException exception) {
                throw new NovelProblem("AUDIO_TIMEOUT", 504);
            }
        }

        // 원문 전체를 일괄 생성하지 않는다. 최대 두 개의 요청만 동시에 합성한다.
        boolean acquired = false;
        try {
            // 최초 cache miss 뒤 다른 owner가 완료했을 수도 있어 singleflight 소유권 획득 후 재확인한다.
            synchronized (cache) {
                evict();
                CachedAudio existing = cache.get(key);
                if (existing != null) {
                    future.complete(existing.speech());
                    return new Obtained(existing.speech(), "HIT");
                }
            }
            acquired = slots.tryAcquire();
            if (!acquired) {
                throw new NovelProblem("AUDIO_QUEUE_FULL", 429, true, 1000);
            }

            // 음성 자체의 슬롯을 확보한 뒤 전역 스케줄러에서 즉시 시작한다. 대기 작업을 등록하지 않는다.
            long deadline = System.nanoTime() + java.util.concurrent.TimeUnit.SECONDS.toNanos(30);
            var running = scheduler.submitImmediate("audio", 2, deadline,
                    ignored
                    -> {},
                    ()
                            -> ai.synthesize(traceId, UUID.randomUUID().toString(), text, language,
                                    Math.max(1,
                                            java.util.concurrent.TimeUnit.NANOSECONDS.toMillis(
                                                    deadline - System.nanoTime()))));

            // 실행 실패나 요청 중단은 대기 중인 호출에도 전달한다. 인터럽트 상태는 호출 스레드에 복원한다.
            NovelPorts.Speech speech;
            try {
                speech = running.get(30, java.util.concurrent.TimeUnit.SECONDS);
            } catch (Exception exception) {
                if (!running.isDone())
                    running.cancel(true);
                if (exception instanceof InterruptedException)
                    Thread.currentThread().interrupt();
                if (exception.getCause() instanceof NovelProblem problem)
                    throw problem;
                throw new NovelProblem(exception instanceof java.util.concurrent.TimeoutException
                                ? "AUDIO_TIMEOUT"
                                : "AUDIO_GENERATION_FAILED",
                        502);
            }

            // 음원을 저장한 다음 합류자를 깨워, 직후에 온 호출도 같은 결과를 찾게 한다.
            synchronized (cache) {
                int bytes = speech.audioBase64().length() * 2;
                cache.put(key, new CachedAudio(speech, System.currentTimeMillis() + 900_000, bytes));
                cacheBytes += bytes;
                evict();
            }
            future.complete(speech);
            return new Obtained(speech, "MISS");
        } catch (RuntimeException exception) {
            future.completeExceptionally(exception);
            throw exception;
        } finally {
            // 내 작업 등록만 지우고 실제로 잡은 음성 슬롯만 돌려준다.
            pending.remove(key, future);
            if (acquired) {
                slots.release();
            }
        }
    }

    // 호출자는 캐시 잠금을 보유한다. 만료·개수·메모리 한도를 적용하며 제거한 항목의 바이트를 함께 차감한다.
    private void evict() {
        Iterator<Map.Entry<String, CachedAudio>> iterator = cache.entrySet().iterator();
        while (iterator.hasNext()) {
            CachedAudio value = iterator.next().getValue();
            if (value.expiresAt() <= System.currentTimeMillis()
                    || cache.size() > 128
                    || cacheBytes > 32_000_000) {
                cacheBytes -= value.bytes();
                iterator.remove();
            }
        }
    }
}
