package jp.co.translacat.novel.domain;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;

public final class SentenceSegmenter {
    public static final String VERSION = "ja-boundaries-v1";
    public enum Policy {
        LEGACY_V1(VERSION),
        QUOTE_V2("ja-boundaries-v2-quotes");
        private final String version;
        Policy(String version) {
            this.version = version;
        }
        public String version() {
            return version;
        }
    }
    public static final int MAX_SOURCE_CHARS = 100_000;
    private static final int MAX_UNIT_CHARS = 1500;
    private final Policy policy;
    public SentenceSegmenter() {
        this(Policy.LEGACY_V1);
    }
    public SentenceSegmenter(Policy policy) {
        this.policy = java.util.Objects.requireNonNull(policy);
    }

    /** 루비가 없는 원문을 설정된 정책에 따라 나누고 회차 버전과 세그먼트 ID를 반환한다. */
    public SourceEpisode segment(EpisodeKey key, String title, List<String> paragraphs, String previous, String next) {
        return segment(key, title, paragraphs, previous, next, List.of());
    }

    /**
     * 회차 원문과 선택 루비를 검증하고 원문 순서·공백·문자 범위를 보존한 세그먼트를 반환한다.
     * 원문의 크기 또는 조각 수를 넘으면 413, 루비의 문단 수나 범위가 원문과 맞지 않으면 422를 전달한다.
     */
    public SourceEpisode segment(EpisodeKey key, String title, List<String> paragraphs, String previous, String next,
            List<List<SourceEpisode.RubyToken>> ruby) {
        // 문단의 수, 길이와 null 여부를 먼저 확인해 버전 계산과 범위 처리에 유효한 원문만 전달한다.
        if (paragraphs == null
                || paragraphs.isEmpty()
                || paragraphs.size() > 3000
                || paragraphs.stream().anyMatch(p -> p == null)
                || paragraphs.stream().mapToInt(String::length).sum() > MAX_SOURCE_CHARS) {
            throw new NovelProblem("SOURCE_SIZE_INVALID", 413);
        }

        // 문단의 길이도 지문에 넣어 같은 글자라도 문단 경계가 다르면 서로 다른 버전이 되게 한다.
        StringBuilder identity = new StringBuilder(key.value()).append('|').append(policy.version());
        for (String paragraph : paragraphs) {
            identity.append('|').append(paragraph.length()).append(':').append(paragraph);
        }

        // 유효한 루비 위치와 독음을 지문에 포함한다. 분할 전 버전을 확정해야 각 ID를 안정적으로 계산할 수 있다.
        if (!ruby.isEmpty()) {
            if (ruby.size() != paragraphs.size()) {
                throw new NovelProblem("SOURCE_RUBY_INVALID", 422);
            }

            for (int p = 0; p < ruby.size(); p++) {
                int previousEnd = 0;
                for (SourceEpisode.RubyToken token : ruby.get(p)) {
                    if (token.startOffset() < previousEnd
                            || token.endOffset() <= token.startOffset()
                            || token.endOffset() > paragraphs.get(p).length()
                            || token.text().length() > MAX_UNIT_CHARS
                            || token.reading().length() > 500
                            || !paragraphs.get(p)
                                    .substring(token.startOffset(), token.endOffset())
                                    .equals(token.text())) {
                        throw new NovelProblem("SOURCE_RUBY_INVALID", 422);
                    }

                    previousEnd = token.endOffset();
                    identity.append('|')
                            .append(p)
                            .append(':')
                            .append(token.startOffset())
                            .append(':')
                            .append(token.endOffset())
                            .append(':')
                            .append(token.reading().length())
                            .append(':')
                            .append(token.reading());
                }
            }
        }

        // 문단과 읽기 주석의 지문이 준비된 뒤 회차 버전을 만들고 각 세그먼트의 ID에 사용한다.
        String revision = hash(identity.toString());
        List<SourceEpisode.Segment> segments = new ArrayList<>();

        // 원문을 substring으로 분리하여 공백, 빈 문단, 대사 닫힘 문자를 모두 보존한다.
        for (int p = 0; p < paragraphs.size(); p++) {
            String paragraph = paragraphs.get(p);
            String paragraphId = revision.substring(0, 16) + "-p" + p;
            int start = 0;
            do {
                int end = boundary(paragraph, start);
                List<SourceEpisode.RubyToken> annotations = ruby.isEmpty() ? List.of() : ruby.get(p);
                // 잘리는 위치가 루비를 가르면 그 표기의 끝까지 포함시킨다.
                for (SourceEpisode.RubyToken token : annotations) {
                    if (token.startOffset() < end && token.endOffset() > end) {
                        end = token.endOffset();
                    }
                }

                // 경계를 확정한 뒤 원문을 자르고, 루비 위치를 세그먼트 기준으로 옮긴다.
                String text = paragraph.substring(start, end);
                List<SourceEpisode.RubyToken> tokens = new ArrayList<>();
                for (SourceEpisode.RubyToken token : annotations) {
                    if (token.startOffset() >= start && token.endOffset() <= end) {
                        tokens.add(new SourceEpisode.RubyToken(
                                token.startOffset() - start, token.endOffset() - start, token.text(), token.reading()));
                    }
                }
                segments.add(new SourceEpisode.Segment(
                        paragraphId + "-s" + start, paragraphId, segments.size(), p, start, end, text, text, tokens));
                if (segments.size() > 3000)
                    throw new NovelProblem("SOURCE_SEGMENTS_EXCEEDED", 413);

                start = end;
            } while (start < paragraph.length());
        }
        if (segments.size() > 3000) {
            throw new NovelProblem("SOURCE_SEGMENTS_EXCEEDED", 413);
        }
        return new SourceEpisode(revision, policy.version(), title, previous, next, segments);
    }

    // 문단의 start에서 분할 정책에 맞는 끝 위치를 구한다. 이 단계에서 서로게이트 쌍 사이는 경계로 고르지 않는다.
    private int boundary(String text, int start) {
        int limit = Math.min(text.length(), start + MAX_UNIT_CHARS);
        if (limit < text.length() && Character.isHighSurrogate(text.charAt(limit - 1))) {
            limit--;
        }

        // 길이 상한을 먼저 안전하게 맞춘 뒤 정책을 선택해 두 방식이 같은 범위를 사용하게 한다.
        if (policy == Policy.QUOTE_V2)
            return quotedBoundary(text, start, limit);

        for (int i = start; i < limit; i++) {
            char ch = text.charAt(i);
            if ("。！？!?\n".indexOf(ch) < 0) {
                continue;
            }

            int end = i + 1;
            while (end < limit && "。！？!?」』）】〕〉》”’\"".indexOf(text.charAt(end)) >= 0) {
                end++;
            }
            return end;
        }
        return limit;
    }

    // 인용 부호가 열린 동안 대사 중간의 구두점으로 자르지 않는다. 호출자는 이번 후보의 UTF-16 범위를 제공한다.
    private int quotedBoundary(String text, int start, int limit) {
        // 길이 또는 루비 때문에 앞부분이 이미 잘렸을 수 있다. 처음부터 스택을 채워 현재 범위의 인용 깊이를 복원한다.
        var closings = new java.util.ArrayDeque<Character>();
        for (int i = 0; i < limit; i++) {
            char ch = text.charAt(i);
            char close = switch (ch) {
                case '「' -> '」';
                case '『' -> '』';
                case '“' -> '”';
                case '‘' -> '’';
                default -> 0;
            };
            if (close != 0) {
                closings.push(close);
                continue;
            }

            boolean closedQuote = !closings.isEmpty() && closings.peek() == ch;
            if (closedQuote)
                closings.pop();
            if (i < start || !closings.isEmpty())
                continue;

            // 최상위 인용이 닫힌 뒤 곧바로 다음 인용이 이어질 때만 대사 사이를 자른다. 조사나 서술은 앞 대사와 유지한다.
            if (closedQuote) {
                int next = i + 1;
                while (next < text.length() && Character.isWhitespace(text.charAt(next)))
                    next++;
                if (next < text.length() && "「『“‘".indexOf(text.charAt(next)) >= 0)
                    return i + 1;
            }
            if ("。！？!?\n".indexOf(ch) < 0)
                continue;

            int end = i + 1;
            while (end < limit && "。！？!?）】〕〉》".indexOf(text.charAt(end)) >= 0)
                end++;
            return end;
        }
        return limit;
    }

    /** UTF-8 문자열의 SHA-256을 16진수로 반환한다. 알고리즘을 초기화할 수 없으면 내부 상태 오류를 던진다. */
    public static String hash(String text) {
        try {
            return HexFormat.of().formatHex(
                    MessageDigest.getInstance("SHA-256").digest(text.getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException exception) {
            throw new IllegalStateException("SHA256_UNAVAILABLE");
        }
    }
}
