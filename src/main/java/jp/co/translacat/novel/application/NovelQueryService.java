package jp.co.translacat.novel.application;

import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.domain.TranslationPolicy;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

import java.util.concurrent.Semaphore;

@Service
public class NovelQueryService {
    private final NovelRepository store;
    private final NovelPorts.Source sourcePort;
    private final NovelPorts.Ai ai;
    private final long ttlMillis;
    private final NovelExecutionSettings settings;
    private final Object[] fetchLocks =
            java.util.stream.IntStream.range(0, 64).mapToObj(ignored -> new Object()).toArray();
    private final Semaphore sourceSlots = new Semaphore(4);

    /** 基本の翻訳実行設定を使う。原文キャッシュの TTL は委譲先で 1 秒から 1 日に制限する。 */
    public NovelQueryService(NovelRepository store, NovelPorts.Source sourcePort, NovelPorts.Ai ai, long ttlSeconds) {
        this(store, sourcePort, ai, ttlSeconds, NovelExecutionSettings.baseline());
    }

    /** 保存・原文取得・AI の各ポートを受け取り、構成した翻訳設定で読書画面の取得を処理する。 */
    @org.springframework.beans.factory.annotation.Autowired
    public NovelQueryService(NovelRepository store, NovelPorts.Source sourcePort, NovelPorts.Ai ai,
            @Value("${novel.source.ttl-seconds:600}") long ttlSeconds, NovelExecutionSettings settings) {
        this.store = store;
        this.sourcePort = sourcePort;
        this.ai = ai;
        this.ttlMillis = Math.clamp(ttlSeconds, 1, 86400) * 1000;
        this.settings = settings;
    }

    /**
     * 回と利用者の現在の原文・用語集に対応する読書用スナップショットを返す。
     * 原文が未取得または期限切れなら取得・保存し、対応する翻訳ジョブがあれば放置状態を失効させる。
     */
    public ReaderSnapshot reader(EpisodeKey key, long actorId) {
        // 原文の版と利用者の用語集の版を先に確定し、別の版の翻訳を読書画面に混ぜない。
        SourceEpisode source = source(key);
        String glossaryVersion = store.glossary(key, actorId).version();
        long started = System.nanoTime();
        String cacheKey = cacheKey(key, source, actorId, glossaryVersion);

        // 放置済みの状態を更新してから、画面に返す進捗の値を作る。
        NovelRepository.Job job = store.byCache(cacheKey).orElse(null);
        if (job != null) {
            job = store.expireAbandoned(job, source);
        }
        RequestTrace.duration("dbCacheMs", started);
        return snapshot(key, source, job, glossaryVersion);
    }

    /**
     * 回の原文を現在の分割ポリシーで取得する。保存済み原文が新しければ外部取得を省く。
     * 取得枠が埋まっていれば再試行可能な 429、保存済みの分割方式が異なれば 409 を返す。
     */
    public SourceEpisode source(EpisodeKey key) {
        // 有効な保存済み原文を先に確認し、キャッシュヒットだけの要求に外部取得枠を消費しない。
        long cacheStarted = System.nanoTime();
        NovelRepository.StoredSource existing = store.current(key).orElse(null);
        RequestTrace.duration("dbCacheMs", cacheStarted);
        if (existing != null)
            requireSegmentationPolicy(existing.source());
        if (existing != null && System.currentTimeMillis() - existing.fetchedAt() < ttlMillis) {
            return existing.source();
        }

        // 取得が必要な要求だけに同時実行枠を使う。待機を増やさず呼び出し元へ再試行を返す。
        if (!sourceSlots.tryAcquire()) {
            throw new NovelProblem("SOURCE_QUEUE_FULL", 429, true, 1000);
        }

        Object lock = fetchLocks[Math.floorMod(key.value().hashCode(), fetchLocks.length)];
        long sourceQueueStarted = System.nanoTime();
        try {
            synchronized (lock) {
                RequestTrace.duration("sourceQueueMs", sourceQueueStarted);
                // ロック待機中に別の要求が保存した可能性があるため、取得を始める前に同じ回の原文を再確認する。
                existing = store.current(key).orElse(null);
                if (existing != null)
                    requireSegmentationPolicy(existing.source());
                if (existing != null && System.currentTimeMillis() - existing.fetchedAt() < ttlMillis) {
                    return existing.source();
                }

                // 取得を始めた時刻を保存処理にも渡し、取得結果を返す前に分割方式を検証する。
                long started = System.currentTimeMillis();
                RequestTrace.fetchedSource();
                long fetchStarted = System.nanoTime();
                SourceEpisode fetched = sourcePort.fetch(key);
                requireSegmentationPolicy(fetched);
                RequestTrace.duration("sourceFetchParseMs", fetchStarted);

                // 保存側が確定した版を返し、取得しただけで確定していない原文を応答に出さない。
                long commitStarted = System.nanoTime();
                SourceEpisode saved = store.saveSource(key, fetched, started);
                RequestTrace.duration("sourceCommitMs", commitStarted);
                return saved;
            }
        } finally {
            // キャッシュ再確認で返った場合も、取得中に失敗した場合も実行枠を返す。
            sourceSlots.release();
        }
    }

    /**
     * 回・利用者・ジョブ ID に対応する翻訳の進捗を返し、放置判定を反映する。
     * 現在の原文の版または翻訳ポリシーがジョブと異なる場合は 409 を返す。
     */
    public ReaderSnapshot status(EpisodeKey key, long actorId, String jobId) {
        long started = System.nanoTime();
        // 所有者と回にひもづくジョブだけを参照し、現在の原文と一致してから失効判定を行う。
        NovelRepository.Job job = store.byId(key, jobId, actorId);
        SourceEpisode current = requireCurrentRevision(key, job.revision());
        job = store.expireAbandoned(job, current);

        // 現在の用語集を含むキーを再計算し、利用者の現在の設定と一致する結果だけを返す。
        String glossaryVersion = store.glossary(key, actorId).version();
        String expectedCache = cacheKey(key, current, actorId, glossaryVersion);
        if (!job.cacheKey().equals(expectedCache)) {
            throw new NovelProblem("TRANSLATION_POLICY_CHANGED", 409);
        }

        RequestTrace.duration("dbCacheMs", started);
        return snapshot(key, current, job, glossaryVersion);
    }

    /** 保存済みの原文を返す。未取得、分割方式の不一致、版の欠落・変更はそれぞれ 409 とする。 */
    public SourceEpisode requireCurrentRevision(EpisodeKey key, String revision) {
        long started = System.nanoTime();
        SourceEpisode source =
                store.current(key).orElseThrow(() -> new NovelProblem("SOURCE_NOT_LOADED", 409)).source();
        requireSegmentationPolicy(source);
        RequestTrace.duration("dbCacheMs", started);

        // 原文の存在と分割方式を確認した後、呼び出し元が持つ版を現在の版と比較する。
        if (revision == null || !source.revision().equals(revision)) {
            throw new NovelProblem("SOURCE_REVISION_CHANGED", 409);
        }
        return source;
    }

    /** 回と利用者に対応する有効な用語集を保存ポートから取得する。 */
    public NovelRepository.Glossary glossary(EpisodeKey key, long actorId) {
        return store.glossary(key, actorId);
    }

    /** 現在の実行設定で原文の長さに合う方針を選び、利用者と用語集の版を含むキャッシュキーを返す。 */
    public String cacheKey(EpisodeKey key, SourceEpisode source, long actor, String glossary) {
        return cacheKey(key, source, actor, glossary, resolve(source));
    }

    /**
     * 呼び出し元が確定した方針からキャッシュキーを返す。
     * 選択時の原文と渡された原文の版がずれていれば、別の版のキーの生成を 409 で拒む。
     */
    public String cacheKey(EpisodeKey key, SourceEpisode source, long actor, String glossary,
            jp.co.translacat.novel.domain.TranslationLengthPolicy.Resolution selection) {
        requireSegmentationPolicy(source);
        if (!source.revision().equals(selection.sourceRevision()))
            throw new NovelProblem("SOURCE_REVISION_CHANGED", 409);
        return new TranslationPolicy().cacheKey(key, source, actor, ai.model(), glossary, selection.options());
    }

    /** 原文の分割方式を検証し、現在の実行設定からこの原文に適用する翻訳方針を確定する。 */
    public jp.co.translacat.novel.domain.TranslationLengthPolicy.Resolution resolve(SourceEpisode source) {
        requireSegmentationPolicy(source);
        return jp.co.translacat.novel.domain.TranslationLengthPolicy.resolve(source, settings.options(ai));
    }

    // 保存済みの区切りはセグメント ID に影響するため、方式の不一致は暗黙に分割し直さず失敗として扱う。
    private void requireSegmentationPolicy(SourceEpisode source) {
        if (!source.segmentationVersion().equals(settings.options(ai).segmentationPolicy().version())) {
            // Opt-in experiments need a separate source namespace/DB; never re-segment stored data implicitly.
            throw new NovelProblem("SOURCE_SEGMENTATION_POLICY_MISMATCH", 409);
        }
    }

    /**
     * 原文に任意のジョブの診断、直近の修復、現在の音声ポリシーを添えて返す。
     * ジョブの所有者と原文の版は呼び出し元で検証する。ジョブがなければ原文のみの状態を返す。
     */
    public ReaderSnapshot snapshot(EpisodeKey key, SourceEpisode source, NovelRepository.Job job, String glossary) {
        // 修復の診断は先に選んだ同じ修復レコードに対して取得する。
        var repair = job == null ? null : store.latestRepair(job).orElse(null);
        return ReaderSnapshot.of(key, source, job, glossary)
                .withDiagnostics(job == null ? java.util.Map.of() : store.diagnostics(job))
                .withRecovery(repair, job == null ? null : store.initialAttemptState(job),
                        repair == null ? java.util.Map.of() : store.repairDiagnostics(repair))
                .withAudioPolicy(NovelAudioService.POLICY_VERSION + "|" + ai.speechModel());
    }
}
