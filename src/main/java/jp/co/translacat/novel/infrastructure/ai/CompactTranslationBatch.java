package jp.co.translacat.novel.infrastructure.ai;

import com.fasterxml.jackson.databind.JsonNode;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SourceEpisode;
import jp.co.translacat.novel.domain.TranslationOptions;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;

/** 한 Provider 요청 안에서만 유효한 짧은 ID와 canonical ID의 불변 일대일 대응. */
public final class CompactTranslationBatch {
    private final List<SourceEpisode.Segment> wireSegments;
    private final Map<String, String> canonicalByWire;

    private CompactTranslationBatch(List<SourceEpisode.Segment> wireSegments, Map<String, String> canonicalByWire) {
        this.wireSegments = List.copyOf(wireSegments);
        this.canonicalByWire = Map.copyOf(canonicalByWire);
    }

    /**
     * 한 요청의 세그먼트 순서를 유지하며 공급자용 짧은 ID를 할당한다.
     * 비어 있거나 크기 범위를 벗어난 배치, null 또는 중복 원본 ID는 내부 계약 오류로 처리한다.
     */
    public static CompactTranslationBatch of(List<SourceEpisode.Segment> source) {
        if (source == null || source.isEmpty() || source.size() > 3000) {
            throw new NovelProblem("TRANSLATION_BATCH_INVALID", 500);
        }

        List<SourceEpisode.Segment> wire = new ArrayList<>();
        Map<String, String> ids = new HashMap<>();
        var canonicalIds = new HashSet<String>();

        // 원문 text가 같아도 서로 다른 위치의 canonical ID를 합치지 않는다.
        for (int index = 0; index < source.size(); index++) {
            SourceEpisode.Segment segment = source.get(index);
            if (segment == null || segment.id() == null || !canonicalIds.add(segment.id())) {
                throw new NovelProblem("TRANSLATION_BATCH_INVALID", 500);
            }

            // 원본 위치가 유효하고 유일한 경우에만 그 위치의 짧은 ID와 복원 정보를 함께 추가한다.
            String alias = "s" + index;
            ids.put(alias, segment.id());
            wire.add(new SourceEpisode.Segment(alias, segment.paragraphId(), segment.order(), segment.paragraphIndex(),
                    segment.startOffset(), segment.endOffset(), segment.rawJa(), segment.plainJa(),
                    segment.rubyTokens()));
        }
        return new CompactTranslationBatch(wire, ids);
    }

    /** 이 배치에만 유효한 짧은 ID를 사용하는 요청 순서의 세그먼트 사본을 반환한다. */
    public List<SourceEpisode.Segment> wireSegments() {
        return wireSegments;
    }

    /** 기본 배열 응답 계약으로 공급자 출력을 원본 ID에 복원한다. */
    public Map<String, String> restore(JsonNode output) {
        return restore(output, TranslationOptions.ResponseShape.ARRAY_V2);
    }

    /** 지정한 응답 형태를 확인하고 기본 내용 정책으로 원본 ID를 복원한다. */
    public Map<String, String> restore(JsonNode output, TranslationOptions.ResponseShape shape) {
        return restore(output, shape, TranslationOptions.ValidationPolicy.BASIC_V1);
    }

    /**
     * 공급자 응답을 검증한 뒤 원본 ID와 요청 순서를 복원한 읽기 전용 결과를 반환한다.
     * 유효하지 않은 전체 응답은 오류로 전달하며 성공한 일부 항목을 반환하지 않는다.
     */
    public Map<String, String> restore(
            JsonNode output, TranslationOptions.ResponseShape shape, TranslationOptions.ValidationPolicy policy) {
        // 누락·중복·추가·잘못된 타입을 모두 검사한 후에만 canonical ID로 복원한다.
        Map<String, String> validated = shape != TranslationOptions.ResponseShape.ARRAY_V2
                ? new StrictTranslationValidator().validateKeyed(output, wireSegments, policy)
                : new StrictTranslationValidator().validate(output, wireSegments, policy);

        // 반환된 필드 순서 대신 이 요청의 세그먼트 순서로 순회해 올바른 원본 ID에 붙인다.
        Map<String, String> restored = new java.util.LinkedHashMap<>();
        wireSegments.forEach(segment -> restored.put(canonicalByWire.get(segment.id()), validated.get(segment.id())));
        return java.util.Collections.unmodifiableMap(restored);
    }
}
