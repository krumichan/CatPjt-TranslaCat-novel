package jp.co.translacat.novel;

import jp.co.translacat.novel.domain.*;
import org.junit.jupiter.api.Test;
import java.util.List;
import static org.assertj.core.api.Assertions.*;

/** 独立 authored boundary fixtures; expected Korean translations are never inputs. */
class QuoteBoundaryTest {
    private final EpisodeKey key = new EpisodeKey("syosyetu", "n2604qf", "901");
    private SentenceSegmenter candidate() { return new SentenceSegmenter(SentenceSegmenter.Policy.QUOTE_V2); }

    @Test void completeUtterancesKeepInternalStopsAndSplitAdjacentSpeakers() {
        assertUnits("「まだ開いている。先に入ろう」「私は待つ」「では、あとで」",
                "「まだ開いている。先に入ろう」", "「私は待つ」", "「では、あとで」");
        assertUnits("「ここ？」「そこだよ！」「分かった」", "「ここ？」", "「そこだよ！」", "「分かった」");
    }
    // 入れ子の引用、地の文の話者提示、否定表現を引用元の文に残し、続く別発言と区切れることを確認する。
    @Test
    void quotedAttributionNegationAndNestedQuotesStayWithTheirSentence() {
        assertUnits("彼は「終わった。すべて」とは言わなかった。妹は黙った。",
                "彼は「終わった。すべて」とは言わなかった。", "妹は黙った。");
        assertUnits("「『帰る』と言った。覚えている？」と彼女は聞いた。「覚えている」と弟は答えた。",
                "「『帰る』と言った。覚えている？」と彼女は聞いた。", "「覚えている」と弟は答えた。");
        assertUnits("「そう」と言った。『違う』とは言わなかった。", "「そう」と言った。", "『違う』とは言わなかった。");
    }
    // UTF-16 のルビと空白を保持し、長い引用もサロゲートペアを壊さずに元の文字を復元できることを確認する。
    @Test
    void rubyOffsetsWhitespaceSurrogatesAndLongQuotesReconstructExactly() {
        String text = "「旅。明日」と答えた。\n　次へ😀。";
        var tokens = List.of(new SourceEpisode.RubyToken(1, 5, "旅。明日", "たびあす"));

        // ルビと空白を含む段落を先に分割し、再結合した文字列とルビの位置を突き合わせる。
        var source = candidate().segment(key, "題", List.of(text, "\u00a0\ufeff"), null, null, List.of(tokens, List.of()));
        assertThat(source.segments().stream()
                .filter(s -> s.paragraphIndex() == 0)
                .map(SourceEpisode.Segment::plainJa)
                .reduce("", String::concat))
                .isEqualTo(text);
        assertThat(source.segments().getFirst().rubyTokens()).containsExactly(tokens.getFirst());

        // 同じ比較を強制分割が入る長い引用にも行い、各断片の端で補助平面文字が壊れていないか確認する。
        String longQuote = "「" + "😀。".repeat(900) + "終わり」次だ。";
        var longSource = candidate().segment(key, "", List.of(longQuote), null, null);
        assertThat(longSource.segments().stream().map(SourceEpisode.Segment::plainJa).reduce("", String::concat)).isEqualTo(longQuote);
        // 全文の再結合を確認した後、各断片の両端が文字の途中で切れていないことを調べる。
        assertThat(longSource.segments()).allSatisfy(s -> {
            assertThat(s.plainJa().length()).isLessThanOrEqualTo(1500);
            assertThat(Character.isHighSurrogate(s.plainJa().charAt(s.plainJa().length() - 1))).isFalse();
            assertThat(Character.isLowSurrogate(s.plainJa().charAt(0))).isFalse();
        });
    }
    // 既存の既定方針と明示選択した引用対応方針の原文版・キャッシュを分け、方針を混ぜた要求は拒否する。
    @Test
    void oldDefaultIdentityAndCacheRemainSeparateFromTheOptInCandidate() {
        String text = "「まだ開いている。先に入ろう」「私は待つ」";
        var original = new SentenceSegmenter().segment(key, "", List.of(text), null, null);
        var candidate = candidate().segment(key, "", List.of(text), null, null);
        assertThat(original.segmentationVersion()).isEqualTo("ja-boundaries-v1");
        assertThat(original.revision()).isEqualTo(SentenceSegmenter.hash(key.value() + "|ja-boundaries-v1|" + text.length() + ":" + text));
        assertThat(original.segments().stream().map(SourceEpisode.Segment::plainJa)).containsExactly("「まだ開いている。", "先に入ろう」「私は待つ」");
        assertThat(candidate.segmentationVersion()).isEqualTo("ja-boundaries-v2-quotes");
        assertThat(candidate.revision()).isNotEqualTo(original.revision());
        var oldOptions = TranslationOptions.baseline("test|legacy|none|8192|standard");
        var newOptions = new TranslationOptions(0, 2, TranslationOptions.Strategy.LEGACY, TranslationOptions.Context.CURRENT,
                8192, oldOptions.profileIdentity(), oldOptions.responseShape(), SentenceSegmenter.Policy.QUOTE_V2);
        assertThat(oldOptions.fingerprint()).isNotEqualTo(newOptions.fingerprint());
        var policy = new TranslationPolicy();
        assertThat(policy.cacheKey(key, original, 1, "test", "empty-v1", oldOptions))
                .isNotEqualTo(policy.cacheKey(key, candidate, 1, "test", "empty-v1", newOptions));
        assertThatThrownBy(() -> new TranslationPlanner().plan(original, newOptions)).hasMessage("SOURCE_SEGMENTATION_POLICY_MISMATCH");
        assertThatThrownBy(() -> new TranslationPlanner().plan(candidate, oldOptions)).hasMessage("SOURCE_SEGMENTATION_POLICY_MISMATCH");
        assertThat(new TranslationPlanner().plan(candidate, newOptions).segmentationVersion()).isEqualTo(candidate.segmentationVersion());
    }
    // 閉じていない複数行の引用でも文字を落とさず、分割上限と後続段落を維持することを確認する。
    @Test
    void unmatchedAndMultilineQuotesPreserveEverySourceCharacterWithinSafetyBounds() {
        String text = "　「閉じていない。\nそれでも続きを消さない。" + "文。".repeat(900);
        var source = candidate().segment(key, "", List.of(text, "最後。"), null, null);
        assertThat(source.segments().stream()
                .filter(s -> s.paragraphIndex() == 0)
                .map(SourceEpisode.Segment::plainJa)
                .reduce("", String::concat))
                .isEqualTo(text);
        assertThat(source.segments()).allSatisfy(s -> assertThat(s.plainJa().length()).isLessThanOrEqualTo(1500));
        assertThat(source.segments().getLast().plainJa()).isEqualTo("最後。");
    }
    // 指定された分割結果を原文と比較し、並べ直すと元の全文に戻ることを確認する。
    private void assertUnits(String text, String... expected) {
        var source = candidate().segment(key, "", List.of(text), null, null);
        assertThat(source.segments().stream().map(SourceEpisode.Segment::plainJa)).containsExactly(expected);
        assertThat(String.join("", expected)).isEqualTo(text);
    }
}
