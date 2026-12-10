package jp.co.translacat.novel.infrastructure.ai;

import com.fasterxml.jackson.databind.ObjectMapper;
import jp.co.translacat.novel.domain.*;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** 네트워크·DB·AI 호출 없이 제품 계획을 JSONL로 내보내는 검증용 실행 진입점. */
public final class PlanBenchmarkBridge {
    public record Input(List<Case> cases) {}
    public record Case(String id, String platform, String novel, String episode, String title, List<String> paragraphs,
            Map<String, String> glossary, TranslationOptions options, List<List<SourceEpisode.RubyToken>> rubyTokens) {}

    /**
     * 入力 JSON と未作成の出力 JSONL のパスを受け取り、各入力の分割、計画とモデル要求の構造を出力する。
     * 上限外または既存出力があれば停止する。エラーは呼び出し元に伝播し、書き始めたファイルは残ることがある。
     */
    public static void main(String[] args) throws Exception {
        if (args.length != 2)
            throw new IllegalArgumentException("Expected input JSON path and output JSONL path");

        Path input = Path.of(args[0]), output = Path.of(args[1]);
        if (Files.size(input) > 50_000_000)
            throw new IllegalArgumentException("BRIDGE_INPUT_TOO_LARGE");
        if (Files.exists(output))
            throw new IllegalArgumentException("BRIDGE_OUTPUT_EXISTS");

        // ファイルと件数の上限を確認するまで出力を開かない。
        ObjectMapper json = new ObjectMapper();
        Input document = json.readValue(input.toFile(), Input.class);
        if (document.cases() == null || document.cases().size() > 2000)
            throw new IllegalArgumentException("BRIDGE_CASE_LIMIT");

        try (var writer = Files.newBufferedWriter(output)) {
            for (Case item : document.cases()) {
                EpisodeKey key = new EpisodeKey(item.platform() == null ? "syosyetu" : item.platform(),
                        item.novel() == null ? "n2604qf" : item.novel(), item.episode() == null ? "1" : item.episode());
                SourceEpisode source =
                        new SentenceSegmenter(item.options().segmentationPolicy())
                                .segment(key, item.title() == null ? "" : item.title(), item.paragraphs(), null, null,
                                        item.rubyTokens() == null ? List.of() : item.rubyTokens());
                Map<String, String> glossary = item.glossary() == null ? Map.of() : Map.copyOf(item.glossary());

                // 原文の分割が決まった後に適用オプションを一度だけ選び、実際の製品プランに渡す。
                var selection = TranslationLengthPolicy.resolve(source, item.options());
                var options = selection.options();
                var plan = new TranslationPlanner().planResolved(source, selection, !glossary.isEmpty());

                // 選択したプランと応答形式から、各チャンクの要求情報をモデルを呼ばずに再現する。
                List<Map<String, Object>> chunks = new ArrayList<>();
                for (var chunk : plan.chunks()) {
                    var prepared = new TranslationRequestFactory().prepare(chunk.targets(),
                            chunk.context().stream().map(SourceEpisode.Segment::plainJa).toList(), glossary,
                            options.responseShape(), options.annotationPolicy());
                    Map<String, Object> fields = new LinkedHashMap<>();
                    fields.put("index", chunk.index());
                    fields.put("canonicalIds", chunk.targets().stream().map(SourceEpisode.Segment::id).toList());
                    fields.put("sourceCodePoints", chunk.sourceCodePoints());
                    fields.put("estimatedInputTokens", chunk.estimatedInputTokens());
                    fields.put("contextSelection", chunk.contextSelection());
                    fields.put("estimatedOutputTokens", chunk.estimatedOutputTokens());
                    fields.put("data", prepared.data());
                    fields.put("instructions", prepared.instructions());
                    fields.put("responseSchema", prepared.schema());
                    fields.put("schemaName", prepared.schemaName());
                    fields.put("instructionVersion", prepared.instructionVersion());
                    fields.put("schemaVersion", prepared.schemaVersion());
                    fields.put("validationPolicy", options.validationPolicy());
                    fields.put("annotationPolicy", options.annotationPolicy());
                    chunks.add(fields);
                }

                // チャンク情報をそろえた後、入力一件の計画全体を一行にまとめる。
                Map<String, Object> result = new LinkedHashMap<>();
                result.put("id", item.id());
                result.put("source", source);
                result.put("options", options);
                result.put("selection",
                        Map.of("lengthPolicy", options.lengthPolicy(), "policyVersion", selection.policyVersion(),
                                "band", selection.band(), "sourceCodePoints", selection.sourceCodePoints()));
                result.put("requestedN", plan.requestedN());
                result.put("actualN", plan.actualN());
                result.put("requestedC", plan.requestedC());
                result.put("effectiveC", plan.effectiveC());
                result.put("adjustmentReasons", plan.adjustmentReasons());
                result.put("plannerVersion", plan.plannerVersion());
                result.put("policyFingerprint", plan.policyFingerprint());
                result.put("sourceCodePoints", plan.sourceCodePoints());
                result.put("chunks", chunks);
                writer.write(json.writeValueAsString(result));
                writer.newLine();
            }
        }
    }
}
