package jp.co.translacat.novel.domain;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** 문자열을 삭제/요약하지 않고 기존 canonical 문장들의 경계에서만 계획한다. */
public final class TranslationPlanner {
    public record Chunk(int index, List<SourceEpisode.Segment> targets, List<SourceEpisode.Segment> context,
            int sourceCodePoints, int estimatedInputTokens, int estimatedOutputTokens,
            java.util.Map<String, Object> contextSelection) {}
    public record Plan(int requestedN, int actualN, int requestedC, int effectiveC, String strategy,
            String contextPolicy, String responseShape, String segmentationVersion, String validationPolicy,
            String annotationPolicy, String plannerVersion, String policyFingerprint, List<String> adjustmentReasons,
            int sourceCodePoints, List<Chunk> chunks, String lengthPolicy, String lengthPolicyVersion,
            String lengthBand) {}

    public Plan plan(SourceEpisode source, TranslationOptions options) {
        return plan(source, options, false);
    }

    public Plan plan(SourceEpisode source, TranslationOptions options, boolean hasGlossary) {
        return planResolved(source, TranslationLengthPolicy.resolve(source, options), hasGlossary);
    }

    /**
     * 이미 선택한 길이·번역 정책과 같은 원문 리비전을 사용해 실제 청크와 문맥을 만드는 순수 계획이다.
     * 리비전과 분할 정책이 다르거나, 단위가 예산을 넘거나, ID의 누락·중복이 생기면 공급자를 호출하기 전에 오류를 반환한다.
     */
    public Plan planResolved(SourceEpisode source, TranslationLengthPolicy.Resolution selection, boolean hasGlossary) {
        if (!source.revision().equals(selection.sourceRevision()))
            throw new NovelProblem("SOURCE_REVISION_CHANGED", 409);

        TranslationOptions options = selection.options();
        if (!source.segmentationVersion().equals(options.segmentationPolicy().version())) {
            throw new NovelProblem("SOURCE_SEGMENTATION_POLICY_MISMATCH", 409);
        }

        // 정책과 원문 버전이 맞은 뒤 실제 언어 텍스트가 있는 단위만 번역 대상으로 정한다.
        List<SourceEpisode.Segment> targets =
                source.segments()
                        .stream()
                        .filter(s -> !jp.co.translacat.novel.domain.SourceText.isBlank(s.plainJa()))
                        .toList();
        List<String> reasons = new ArrayList<>();
        List<List<SourceEpisode.Segment>> groups;
        if (options.strategy() == TranslationOptions.Strategy.LEGACY) {
            groups = new TranslationPolicy().chunks(targets);
            reasons.add("LEGACY_AUTOMATIC_TOKEN_AND_ITEM_LIMIT");
        } else {
            int count = Math.min(options.requestedChunks(), targets.size());
            if (count < options.requestedChunks())
                reasons.add("FEWER_TARGET_SEGMENTS");
            groups = partition(targets, count, options.strategy());

            // 의미상 균형 있게 자른 그룹도 출력 한도를 초과할 수 있어, 순서를 유지한 채 용량 경계에 맞춰 한 번 더 나눈다.
            List<List<SourceEpisode.Segment>> safe = new ArrayList<>();
            int tokenCap = (int) (options.maxOutputTokens() * .9) - 128;
            for (List<SourceEpisode.Segment> group : groups) {
                List<SourceEpisode.Segment> part = new ArrayList<>();
                int tokens = 0;
                for (SourceEpisode.Segment segment : group) {
                    int weight = outputEstimate(segment);
                    if (weight > tokenCap)
                        throw new NovelProblem("SEGMENT_OUTPUT_BUDGET_EXCEEDED", 422);
                    if (!part.isEmpty() && tokens + weight > tokenCap) {
                        safe.add(List.copyOf(part));
                        part.clear();
                        tokens = 0;
                    }
                    part.add(segment);
                    tokens += weight;
                }
                if (!part.isEmpty())
                    safe.add(List.copyOf(part));
            }
            if (safe.size() > groups.size())
                reasons.add("OUTPUT_TOKEN_SAFETY");
            groups = safe;
        }
        if (groups.size() > 128)
            throw new NovelProblem("TRANSLATION_CHUNK_LIMIT", 413);

        // 최종 경계를 먼저 확정한 뒤 청크별 문맥과 예상 토큰을 계산한다. 다시 나뉜 청크에 이전 문맥을 재사용하지 않는다.
        List<Chunk> chunks = new ArrayList<>();
        for (List<SourceEpisode.Segment> group : groups) {
            var selected = options.context() == TranslationOptions.Context.CONTIGUOUS_WIDE_V2
                    ? contiguousContext(source, group)
                    : new SelectedContext(context(source, group, options.context(), hasGlossary), java.util.Map.of());
            List<SourceEpisode.Segment> context = selected.units();
            int chars = group.stream().mapToInt(TranslationPlanner::codePoints).sum();
            int contextChars = context.stream().mapToInt(TranslationPlanner::codePoints).sum();
            chunks.add(new Chunk(chunks.size(), group, context, chars,
                    (int) Math.ceil((chars + contextChars) * 1.5) + group.size() * 16 + 160,
                    group.stream().mapToInt(TranslationPlanner::outputEstimate).sum(), selected.metadata()));
        }
        // 계획기 버그도 외부 호출 전에 누락·중복을 차단한다.
        List<String> before = targets.stream().map(SourceEpisode.Segment::id).toList();
        List<String> after = chunks.stream().flatMap(c -> c.targets().stream()).map(SourceEpisode.Segment::id).toList();
        if (!before.equals(after) || new HashSet<>(after).size() != after.size()) {
            throw new NovelProblem("TRANSLATION_PLAN_INVALID", 500);
        }
        return new Plan(options.requestedChunks(), chunks.size(), options.requestedConcurrency(),
                Math.min(options.requestedConcurrency(), chunks.size()), options.strategy().name(),
                options.context().name(), options.responseShape().name(), source.segmentationVersion(),
                options.validationPolicy().name(), options.annotationPolicy().name(), TranslationOptions.VERSION,
                options.fingerprint(), List.copyOf(reasons), selection.sourceCodePoints(), List.copyOf(chunks),
                options.lengthPolicy().name(), selection.policyVersion(), selection.band());
    }

    // 선택한 개수에 맞춰 대상 문장을 원래 순서대로 연속된 그룹으로 나눈다.
    // 의미 분할은 문단과 인용문 내부의 절단에 불이익을 주되, 청크마다 대상이 남아 있어야 한다.
    private List<List<SourceEpisode.Segment>> partition(
            List<SourceEpisode.Segment> targets, int count, TranslationOptions.Strategy strategy) {
        List<List<SourceEpisode.Segment>> groups = new ArrayList<>();
        if (targets.isEmpty())
            return groups;

        // 각 절단 후보에 같은 비용 기준을 적용할 수 있게 출력 예상치의 누적 합과 열린 인용문의 깊이를 먼저 계산한다.
        long[] prefix = new long[targets.size() + 1];
        int[] dialogueDepth = new int[targets.size() + 1];
        for (int i = 0; i < targets.size(); i++) {
            prefix[i + 1] = prefix[i] + outputEstimate(targets.get(i));
            int depth = dialogueDepth[i];
            for (int cp : targets.get(i).plainJa().codePoints().toArray()) {
                if (cp == '「' || cp == '『')
                    depth++;
                if (cp == '」' || cp == '』')
                    depth = Math.max(0, depth - 1);
            }
            dialogueDepth[i + 1] = depth;
        }

        // 뒤에 올 청크에도 최소 한 단위씩 남기면서, 균형과 문장 관계를 함께 고려해 현재 경계를 선택한다.
        int start = 0;
        for (int group = 0; group < count - 1; group++) {
            double ideal = prefix[start] + (prefix[targets.size()] - prefix[start]) / (double) (count - group);
            double size = (prefix[targets.size()] - prefix[start]) / (double) (count - group);
            int best = start + 1;
            double bestScore = Double.POSITIVE_INFINITY;
            int max = targets.size() - (count - group - 1);
            for (int cut = start + 1; cut <= max; cut++) {
                double score = Math.abs(prefix[cut] - ideal);
                if (strategy == TranslationOptions.Strategy.SEMANTIC) {
                    if (targets.get(cut - 1).paragraphIndex() == targets.get(cut).paragraphIndex())
                        score += size * .45;
                    if (dialogueDepth[cut] > 0)
                        score += size;
                }
                if (score < bestScore) {
                    best = cut;
                    bestScore = score;
                }
            }
            groups.add(List.copyOf(targets.subList(start, best)));
            start = best;
        }
        groups.add(List.copyOf(targets.subList(start, targets.size())));
        return groups;
    }

    // 연속 범위를 요구하지 않는 정책에서 요청한 그룹 앞뒤의 원문을 참고 문맥으로 선택한다.
    // 그룹 자체는 문맥에 넣지 않고, 선택한 단위는 잘라내지 않고 원래 순서로 반환한다.
    private List<SourceEpisode.Segment> context(SourceEpisode source, List<SourceEpisode.Segment> group,
            TranslationOptions.Context policy, boolean hasGlossary) {
        int first = group.getFirst().order(), last = group.getLast().order();
        if (policy == TranslationOptions.Context.CURRENT) {
            List<SourceEpisode.Segment> current = new ArrayList<>();
            if (!hasGlossary) {
                if (first > 0)
                    current.add(source.segments().get(first - 1));
                if (last + 1 < source.segments().size())
                    current.add(source.segments().get(last + 1));
            } else {
                int chars = 0;
                for (int i = Math.max(0, first - 12); i < Math.min(source.segments().size(), last + 4); i++) {
                    if (i >= first && i <= last)
                        continue;

                    var candidate = source.segments().get(i);
                    if (chars + candidate.plainJa().length() <= 2000) {
                        current.add(candidate);
                        chars += candidate.plainJa().length();
                    }
                }
            }
            return List.copyOf(current);
        }

        int before = policy == TranslationOptions.Context.SMALL            ? 2
                : policy == TranslationOptions.Context.WIDE || hasGlossary ? 12
                                                                           : 1;
        int after = policy == TranslationOptions.Context.SMALL             ? 2
                : policy == TranslationOptions.Context.WIDE || hasGlossary ? 3
                                                                           : 1;
        int maxChars = policy == TranslationOptions.Context.SMALL ? 600 : 4000;
        List<SourceEpisode.Segment> candidates = new ArrayList<>();
        if (policy == TranslationOptions.Context.WIDE) {
            int firstParagraph = group.getFirst().paragraphIndex(), lastParagraph = group.getLast().paragraphIndex();
            for (var candidate : source.segments()) {
                if ((candidate.order() < first || candidate.order() > last)
                        && candidate.paragraphIndex() >= firstParagraph - 1
                        && candidate.paragraphIndex() <= lastParagraph + 1) {
                    candidates.add(candidate);
                }
            }
        } else {
            for (int index = Math.max(0, first - before); index < Math.min(source.segments().size(), last + after + 1);
                    index++) {
                if (index < first || index > last)
                    candidates.add(source.segments().get(index));
            }
        }
        // 가까운 완전한 문장을 우선한다. 문맥을 잘라서 새로운 번역 target으로 만들지 않는다.
        if (policy != TranslationOptions.Context.CURRENT)
            candidates.sort(
                    Comparator.comparingInt(s -> Math.min(Math.abs(s.order() - first), Math.abs(s.order() - last))));

        // 가까운 후보부터 예산에 넣되, 확정된 문맥을 공급자에게 보내기 전에는 원래 원문 순서로 되돌린다.
        List<SourceEpisode.Segment> result = new ArrayList<>();
        int chars = 0;
        for (SourceEpisode.Segment candidate : candidates) {
            int count = codePoints(candidate);
            if (chars + count <= maxChars) {
                result.add(candidate);
                chars += count;
            }
        }
        result.sort(Comparator.comparingInt(SourceEpisode.Segment::order));
        return List.copyOf(result);
    }

    private record SelectedContext(List<SourceEpisode.Segment> units, java.util.Map<String, Object> metadata) {}
    private record DirectionWindow(List<SourceEpisode.Segment> units, int codePoints, Integer stoppedAtOrder) {}

    // 지정 청크 앞뒤에서 바로 이어지는 원문을 별도 코드 포인트 예산으로 수집하고 중단 이유를 포함해 반환한다.
    private SelectedContext contiguousContext(SourceEpisode source, List<SourceEpisode.Segment> targets) {
        int first = targets.getFirst().order(), last = targets.getLast().order();
        // 이전/이후 예산을 따로 적용한다. 가까운 단위가 안 들어가면 먼 문장으로 건너뛰지 않는다.
        var before = directionWindow(source, first - 1, -1, 3000);
        var after = directionWindow(source, last + 1, 1, 1000);
        var units = new ArrayList<>(before.units());
        units.addAll(after.units());

        // 실제로 선택한 앞뒤 범위와 중단 이유를 같이 저장해 문맥 제한을 재현할 수 있게 한다.
        var metadata = new java.util.LinkedHashMap<String, Object>();
        metadata.put("policy", TranslationOptions.Context.CONTIGUOUS_WIDE_V2.name());
        metadata.put("beforeCapCodePoints", 3000);
        metadata.put("afterCapCodePoints", 1000);
        metadata.put("totalCapCodePoints", 4000);
        // 문맥의 빈/공백 단위도 보존하며 원래 코드 포인트 수를 예산에 포함한다.
        metadata.put("blankPolicy", "PRESERVE_AND_COUNT_RAW_CODE_POINTS");
        windowMetadata(metadata, "before", before);
        windowMetadata(metadata, "after", after);
        return new SelectedContext(List.copyOf(units), java.util.Collections.unmodifiableMap(metadata));
    }

    // 바로 이웃한 원문부터 한 방향으로 스캔한다. 예산이 다음 문장을 담지 못하면 그 위치에서 멈추고 해당 순서를 기록한다.
    private DirectionWindow directionWindow(SourceEpisode source, int start, int step, int cap) {
        var units = new ArrayList<SourceEpisode.Segment>();
        int used = 0;
        Integer stoppedAt = null;
        for (int index = start; index >= 0 && index < source.segments().size(); index += step) {
            var candidate = source.segments().get(index);
            int weight = codePoints(candidate);
            if (weight > cap - used) {
                stoppedAt = candidate.order();
                break;
            }

            units.add(candidate);
            used += weight;
        }
        // 수집은 가까운 순서였어도 전송은 항상 원문 순서다. 문자열이나 루비를 자르지 않는다.
        if (step < 0)
            java.util.Collections.reverse(units);
        return new DirectionWindow(List.copyOf(units), used, stoppedAt);
    }

    // 방향별 수집 문자·단위 수와 원문 경계 또는 예산으로 중단된 위치를 메타데이터에 기록한다.
    private void windowMetadata(java.util.Map<String, Object> metadata, String direction, DirectionWindow window) {
        metadata.put(direction + "CodePoints", window.codePoints());
        metadata.put(direction + "Units", window.units().size());
        metadata.put(direction + "FirstOrder", window.units().isEmpty() ? null : window.units().getFirst().order());
        metadata.put(direction + "LastOrder", window.units().isEmpty() ? null : window.units().getLast().order());
        metadata.put(direction + "StoppedAtOrder", window.stoppedAtOrder());
        metadata.put(direction + "StopReason",
                window.stoppedAtOrder() == null ? "SOURCE_EDGE" : "NEAREST_UNIT_EXCEEDS_REMAINING_BUDGET");
    }

    public static int codePoints(SourceEpisode.Segment segment) {
        return segment.plainJa().codePointCount(0, segment.plainJa().length());
    }
    private static int outputEstimate(SourceEpisode.Segment segment) {
        return codePoints(segment) * 2 + 16;
    }
}
