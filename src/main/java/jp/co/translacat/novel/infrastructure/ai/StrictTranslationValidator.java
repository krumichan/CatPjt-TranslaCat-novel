package jp.co.translacat.novel.infrastructure.ai;

import com.fasterxml.jackson.databind.JsonNode;
import jp.co.translacat.novel.domain.NovelProblem;
import jp.co.translacat.novel.domain.SourceEpisode;

import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;

public final class StrictTranslationValidator {
    /**
     * 공급자가 반환한 배열을 세그먼트 ID와 대조한 뒤 요청의 내용 검증 정책을 적용한다.
     * 형태나 내용이 유효하지 않으면 NovelProblem을 던지며 부분 결과는 반환하지 않는다.
     */
    public Map<String, String> validate(JsonNode output, List<SourceEpisode.Segment> expected,
            jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy policy) {
        // 먼저 입력과 출력의 ID 대응을 고정해야 내용 검사에서 다른 문장의 번역을 비교하지 않는다.
        var result = validate(output, expected);
        jp.co.translacat.novel.domain.TranslationContentGuard.validate(expected, result, policy);
        return result;
    }

    /** ID가 키인 응답에서 요청 순서를 복구하고 내용 정책을 적용한 결과를 반환한다. 실패는 NovelProblem으로 전달한다. */
    public Map<String, String> validateKeyed(JsonNode output, List<SourceEpisode.Segment> expected,
            jp.co.translacat.novel.domain.TranslationOptions.ValidationPolicy policy) {
        // 요청한 ID 집합이 정확히 맞는지 먼저 확인하고 나서 원문과 번역 내용을 비교한다.
        var result = validateKeyed(output, expected);
        jp.co.translacat.novel.domain.TranslationContentGuard.validate(expected, result, policy);
        return result;
    }

    /** 배열 응답의 형태와 ID·텍스트를 검증하고 읽기 전용 결과를 반환한다. 원래 화면 순서는 호출자의 원문에서 얻는다. */
    public Map<String, String> validate(JsonNode output, List<SourceEpisode.Segment> expected) {
        // 항목을 해석하기 전에 최상위 응답과 항목 수를 확인해 잘못된 응답을 조기에 거부한다.
        if (output == null
                || !output.isObject()
                || output.size() != 1
                || !output.path("items").isArray()
                || output.path("items").size() != expected.size()) {
            throw invalid();
        }

        Set<String> allowed = new HashSet<>(expected.stream().map(SourceEpisode.Segment::id).toList());
        Map<String, String> result = new HashMap<>();

        // ID 대응을 완전히 확인한 청크만 저장한다. 모델 배열 순서는 화면 정렬에 사용하지 않는다.
        for (JsonNode item : output.path("items")) {
            if (!item.isObject() || item.size() != 2 || !item.path("id").isTextual()
                    || !item.path("text").isTextual()) {
                throw invalid();
            }

            String id = item.path("id").textValue();
            String text = item.path("text").textValue();
            if (!allowed.contains(id)
                    || result.containsKey(id)
                    || jp.co.translacat.novel.domain.SourceText.isBlank(text)
                    || text.length() > 12_000
                    || text.indexOf('\0') >= 0) {
                throw invalid();
            }

            result.put(id, text);
        }

        // 외부 순서와 관계없이 모든 요청 ID가 한 번씩 검증된 뒤에만 결과를 공개한다.
        if (!result.keySet().equals(allowed)) {
            throw invalid();
        }
        return Map.copyOf(result);
    }

    // 응답 원문을 노출하지 않고 재시도 가능한 공급자 응답 형식 오류로 전달한다.
    private NovelProblem invalid() {
        return new NovelProblem("TRANSLATION_SCHEMA_INVALID", 502, true, 0);
    }

    /** 키 집합과 값이 유효한 응답을 원문 ID 순서대로 반환한다. 원시 JSON의 중복 키는 파싱 단계에서 거른다. */
    public Map<String, String> validateKeyed(JsonNode output, List<SourceEpisode.Segment> expected) {
        if (output == null || !output.isObject() || output.size() != expected.size())
            throw invalid();

        Set<String> allowed = new HashSet<>(expected.stream().map(SourceEpisode.Segment::id).toList());
        // 모든 키를 먼저 검증해 누락된 키의 값을 읽거나 불필요한 값을 받아들이지 않는다.
        Set<String> returned = new HashSet<>();
        output.fieldNames().forEachRemaining(returned::add);
        if (!returned.equals(allowed))
            throw invalid();

        // 공급자의 필드 순서 대신 원문 순서로 돌며 타입과 텍스트를 확인한 결과만 담는다.
        Map<String, String> result = new java.util.LinkedHashMap<>();
        for (SourceEpisode.Segment segment : expected) {
            JsonNode item = output.get(segment.id());
            if (!item.isTextual())
                throw invalid();

            String text = item.textValue();
            if (jp.co.translacat.novel.domain.SourceText.isBlank(text) || text.length() > 12000
                    || text.indexOf('\0') >= 0)
                throw invalid();

            result.put(segment.id(), text);
        }
        return java.util.Collections.unmodifiableMap(result);
    }
}
