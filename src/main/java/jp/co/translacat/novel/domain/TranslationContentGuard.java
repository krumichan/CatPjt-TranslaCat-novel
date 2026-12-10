package jp.co.translacat.novel.domain;

import java.util.List;
import java.util.Map;

/** 문자 정보가 전혀 없는 대체값을 거부한다. 번역의 의미나 목표 언어를 판정하지 않는다. */
public final class TranslationContentGuard {
    private TranslationContentGuard() {
    }

    /**
     * 최소 문자 정책이 활성화된 경우 문자나 숫자를 포함한 원본의 번역이 같은 최소 조건을 충족하는지 확인한다.
     * ID 대응은 호출자가 먼저 검증한다. 조건을 만족하지 못한 응답은 재시도 가능한 502 오류가 된다.
     */
    public static void validate(List<SourceEpisode.Segment> source, Map<String, String> translated,
            TranslationOptions.ValidationPolicy policy) {
        if (policy != TranslationOptions.ValidationPolicy.MINIMUM_LETTER_DIGIT_V2)
            return;

        // 원문의 의미 있는 문자가 있는 경우만 확인해 구두점만 있는 원본에 다른 내용을 강제하지 않는다.
        for (var segment : source) {
            String text = translated.get(segment.id());
            // 보조 평면을 포함한 Unicode 문자(L*)와 십진 숫자(Nd)를 코드 포인트 단위로 확인한다.
            if (segment.plainJa().codePoints().anyMatch(Character::isLetterOrDigit)
                    && (text == null || text.codePoints().noneMatch(Character::isLetterOrDigit))) {
                throw new NovelProblem("TRANSLATION_MINIMUM_CONTENT_INVALID", 502, true, 0);
            }
        }
    }
}
