package jp.co.translacat.novel.application;

import jp.co.translacat.novel.domain.EpisodeKey;
import jp.co.translacat.novel.domain.SourceEpisode;

import java.util.List;
import java.util.Map;

public final class NovelPorts {
    private NovelPorts() {
    }

    public interface Source {
        /** 指定された回を取得し、分割済みの原文を返す。取得失敗は実装の原文エラーとして扱う。 */
        SourceEpisode fetch(EpisodeKey key);
    }

    public interface Ai {
        String model();
        String speechModel();
        default String executionIdentity() {
            return model() + "|legacy|none|8192|standard";
        }
        default int maxOutputTokens() {
            return 8192;
        }
        default boolean progressiveAEnabled() {
            return false;
        }

        /** 残り時間内に指定された項目を翻訳する。前後の文脈は参照用で、翻訳対象に含めない。 */
        Translation translate(
                String traceId, List<SourceEpisode.Segment> items, List<String> context, long remainingMillis);

        /** 用語集を受け取る互換性オーバーロード。基本実装では既存の呼び出し形式に委譲する。 */
        default Translation translate(String traceId, List<SourceEpisode.Segment> items, List<String> context,
                Map<String, String> glossary, long remainingMillis) {
            return translate(traceId, items, context, remainingMillis);
        }

        /** 追跡 ID と呼び出し ID を受け取る。基本の互換性呼び出しでは呼び出し ID を使う。 */
        default Translation translate(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, long remainingMillis) {
            return translate(callId, items, context, glossary, remainingMillis);
        }

        /** 応答形式を受け取る互換性オーバーロード。基本実装の呼び出し契約は引き続き適用される。 */
        default Translation translate(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, long remainingMillis,
                jp.co.translacat.novel.domain.TranslationOptions.ResponseShape shape) {
            return translate(traceId, callId, items, context, glossary, remainingMillis);
        }

        /**
         * 指定の形式と内容ポリシーで翻訳を返す。基本実装は実際のルビ付き入力を扱えない場合に 503 を返す。
         * 実行後は対応する原文を使って内容ポリシーを確認し、不適合な出力を成功として返さない。
         */
        default Translation translate(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, long remainingMillis,
                jp.co.translacat.novel.domain.TranslationOptions.ResponseShape shape,
                jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy validation,
                jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy annotation) {
            // 対応しないルビを指定したときは、接続を始める前に検出する。
            if (annotation != jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy.NONE
                    && items.stream().anyMatch(item -> !item.rubyTokens().isEmpty())) {
                throw new jp.co.translacat.novel.domain.NovelProblem("AI_ANNOTATION_POLICY_UNSUPPORTED", 503);
            }

            var translated = translate(traceId, callId, items, context, glossary, remainingMillis, shape);
            // 結果が得られた後、同じ要求の原文と対応付けて内容を確認する。
            jp.co.translacat.novel.domain.TranslationContentGuard.validate(items, translated.items(), validation);
            return translated;
        }
        default Translation translateProgressive(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, long remainingMillis,
                jp.co.translacat.novel.domain.TranslationOptions.ResponseShape shape,
                jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy validation,
                jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy annotation,
                java.util.function.BiConsumer<SourceEpisode.Segment, String> onSentence) {
            throw new jp.co.translacat.novel.domain.NovelProblem("PROGRESSIVE_UNSUPPORTED", 503);
        }
        default Translation translateProgressive(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, long remainingMillis,
                jp.co.translacat.novel.domain.TranslationOptions.ResponseShape shape,
                jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy validation,
                jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy annotation,
                java.util.function.BiConsumer<SourceEpisode.Segment, String> onSentence,
                java.util.function.BiConsumer<SourceEpisode.Segment, String> onFailure) {
            return translateProgressive(traceId, callId, items, context, glossary, remainingMillis, shape, validation,
                    annotation, onSentence);
        }
        default Translation repair(String traceId, String callId, List<SourceEpisode.Segment> items,
                List<String> context, Map<String, String> glossary, List<Map<String, String>> acceptedReferences,
                long remainingMillis, jp.co.translacat.novel.domain.TranslationOptions.ResponseShape shape,
                jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy validation,
                jp.co.translacat.novel.domain.TranslationOptions.AnnotationPolicy annotation) {
            return translate(traceId, callId, items, context, glossary, remainingMillis, shape, validation, annotation);
        }

        /** 指定言語の一つの音声区間を残り時間内に合成する。 */
        Speech synthesize(String requestId, String text, String language, long remainingMillis);
        default Speech synthesize(String traceId, String callId, String text, String language, long remainingMillis) {
            return synthesize(callId, text, language, remainingMillis);
        }
    }

    public record Translation(Map<String, String> items, String provider, String model, long inputTokens,
            long outputTokens, Map<String, Object> timings) {
        public Translation(
                Map<String, String> items, String provider, String model, long inputTokens, long outputTokens) {
            this(items, provider, model, inputTokens, outputTokens, Map.of());
        }
    }
    public record Speech(String audioBase64, String contentType, Double durationSeconds, String provider, String model,
            Map<String, Object> timings) {
        public Speech(String audioBase64, String contentType, Double durationSeconds, String provider, String model) {
            this(audioBase64, contentType, durationSeconds, provider, model, Map.of());
        }
    }
}
