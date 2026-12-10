package service

import (
	"fmt"
	"strconv"
	"strings"
	"unicode"
	"unicode/utf16"
)

type nativeParagraph struct {
	Text string       `json:"text"`
	Ruby []nativeRuby `json:"rubyTokens"`
}

const springLegacySegmentation = "ja-boundaries-v1"
const springQuoteSegmentation = "ja-boundaries-v2-quotes"

// springSourceRevision は UTF-16 長で囲った原文と注音から Java と同じ revision を計算する。
func springSourceRevision(ep episode, policy string, paragraphs []nativeParagraph) string {
	// Java 側と同じ材料の並びを使う。エピソードと方針に続けて、まず全段落の本文を積む。
	var material strings.Builder
	material.WriteString(ep.sourceKey() + "|" + policy)
	for _, paragraph := range paragraphs {
		fmt.Fprintf(&material, "|%d:%s", len(utf16.Encode([]rune(paragraph.Text))), paragraph.Text)
	}

	// 読みは本文の後ろに段落番号付きで足す。同じ本文でも読みが変われば revision を変える。
	for index, paragraph := range paragraphs {
		for _, ruby := range paragraph.Ruby {
			fmt.Fprintf(&material, "|%d:%d:%d:%d:%s", index, ruby.Start, ruby.End,
				len(utf16.Encode([]rune(ruby.Reading))), ruby.Reading)
		}
	}
	return hash(material.String())
}

// segmentNativeSource は段落形式の原文から revision と区間を source に設定する。
// 既に区間形式なら変更せず成功する。false の場合は入力全体を破棄し、途中まで作った区間を使用しない。
func segmentNativeSource(ep episode, source *nativeSource) bool {
	if len(source.Paragraphs) == 0 {
		return true
	}

	// 段落と区間が混在した入力を拒否してから、境界方針を確定する。未指定なら旧 Java と同じ方針を使う。
	if len(source.Paragraphs) > 3000 || len(source.Segments) != 0 {
		return false
	}
	if source.Segmentation == "" {
		source.Segmentation = springLegacySegmentation
	}
	if source.Segmentation != springLegacySegmentation && source.Segmentation != springQuoteSegmentation {
		return false
	}

	// 切り出し前に本文とルビを同じ UTF-16 座標に揃え、範囲外参照と総量超過を検出する。
	total := 0
	units := make([][]uint16, len(source.Paragraphs))
	for index, paragraph := range source.Paragraphs {
		units[index] = utf16.Encode([]rune(paragraph.Text))
		total += len(units[index])
		if total > 100_000 || !nativeRubyValid(units[index], paragraph.Ruby) {
			return false
		}
	}

	// 入力側から revision を受け取る場合も、Go で計算したものと一致させる。
	computed := springSourceRevision(ep, source.Segmentation, source.Paragraphs)
	if source.Revision != "" && source.Revision != computed {
		return false
	}
	source.Revision = computed

	// revision から再現可能な区間 ID を付ける。読みが境界をまたぐ場合は読みの末尾まで広げてから切り出す。
	for paragraphIndex, paragraph := range source.Paragraphs {
		text := units[paragraphIndex]
		paragraphID := computed[:16] + "-p" + strconv.Itoa(paragraphIndex)
		for start := 0; ; {
			end := nativeSegmentBoundary(text, start, source.Segmentation)
			for _, ruby := range paragraph.Ruby {
				if ruby.Start < end && ruby.End > end {
					end = ruby.End
				}
			}
			plain := string(utf16.Decode(text[start:end]))
			segment := nativeSegment{
				ID: paragraphID + "-s" + strconv.Itoa(start), Paragraph: paragraphID, Order: len(source.Segments),
				ParagraphIndex: paragraphIndex, Start: start, End: end, Raw: plain, Plain: plain, Ruby: []nativeRuby{},
			}
			for _, ruby := range paragraph.Ruby {
				if ruby.Start >= start && ruby.End <= end {
					segment.Ruby = append(segment.Ruby, nativeRuby{ruby.Start - start, ruby.End - start, ruby.Text, ruby.Reading})
				}
			}
			source.Segments = append(source.Segments, segment)
			if len(source.Segments) > 3000 {
				return false
			}
			if end == len(text) {
				break
			}
			start = end
		}
	}

	// すべての区間ができた後で段落形式を落とし、成功結果の表現を一つに揃える。
	source.Paragraphs = nil
	return true
}

// nativeRubyValid は Java と同じ UTF-16 範囲、原文、読みによる Ruby 契約を検証する。
func nativeRubyValid(text []uint16, rubies []nativeRuby) bool {
	// 前の読みの終点から範囲を検証し、安全に切り出せることを確認してから原文と照合する。
	prior := 0
	for _, ruby := range rubies {
		if ruby.Start < prior ||
			ruby.End <= ruby.Start ||
			ruby.End > len(text) ||
			ruby.End-ruby.Start > 1500 ||
			len(utf16.Encode([]rune(ruby.Reading))) > 500 ||
			storyLength(ruby.Reading) == 0 ||
			string(utf16.Decode(text[ruby.Start:ruby.End])) != ruby.Text {
			return false
		}
		prior = ruby.End
	}
	return true
}

// nativeSegmentBoundary は Java の旧句読点境界と quote-v2 の引用境界を維持する。
func nativeSegmentBoundary(text []uint16, start int, policy string) int {
	// 最大長を先に決め、UTF-16 のサロゲートペアの途中なら上限を 1 単位戻す。
	limit := min(len(text), start+1500)
	if limit < len(text) && text[limit-1] >= 0xd800 && text[limit-1] <= 0xdbff {
		limit--
	}

	// 同じ上限の中で方針ごとの終端を探し、旧方針では終端記号に続く閉じ括弧も残す。
	if policy == springQuoteSegmentation {
		return nativeQuoteBoundary(text, start, limit)
	}
	for i := start; i < limit; i++ {
		if !strings.ContainsRune("。！？!?\n", rune(text[i])) {
			continue
		}
		end := i + 1
		for end < limit && strings.ContainsRune("。！？!?」』）】〕〉》”’\"", rune(text[end])) {
			end++
		}
		return end
	}
	return limit
}

// nativeQuoteBoundary は start から limit までの次の区切りを返す。
// 引用途中で分割した場合も、段落先頭から括弧を追跡して、引用の中の句読点を区切りにしない。
func nativeQuoteBoundary(text []uint16, start, limit int) int {
	// 段落先頭から開き記号に対応する閉じ記号を積む。手前の引用状態も後の境界選択に引き継ぐ。
	var closings []uint16
	for i := 0; i < limit; i++ {
		ch := text[i]
		var close uint16
		switch ch {
		case '「':
			close = '」'
		case '『':
			close = '』'
		case '“':
			close = '”'
		case '‘':
			close = '’'
		}
		if close != 0 {
			closings = append(closings, close)
			continue
		}
		closed := len(closings) > 0 && closings[len(closings)-1] == ch
		if closed {
			closings = closings[:len(closings)-1]
		}

		// 括弧の更新後に、現在の区間かつ引用の外側でだけ境界を探す。
		if i < start || len(closings) > 0 {
			continue
		}

		// 引用が閉じて次も引用なら、空白を読み飛ばして隣接する会話を別の区間にする。
		if closed {
			next := i + 1
			for next < len(text) && javaWhitespace(rune(text[next])) {
				next++
			}
			if next < len(text) && strings.ContainsRune("「『“‘", rune(text[next])) {
				return i + 1
			}
		}

		// 引用の境界がなければ外側の終端記号を使い、句読点に続く閉じ記号まで含める。
		if !strings.ContainsRune("。！？!?\n", rune(ch)) {
			continue
		}
		end := i + 1
		for end < limit && strings.ContainsRune("。！？!?）】〕〉》", rune(text[end])) {
			end++
		}
		return end
	}
	return limit
}

// javaWhitespace は Character.isWhitespace(char) の NBSP 例外を含めて同じ区切りを選ぶ。
func javaWhitespace(r rune) bool {
	if r == 0xa0 || r == 0x2007 || r == 0x202f || r == 0x85 {
		return false
	}
	return unicode.IsSpace(r) || r >= 0x1c && r <= 0x1f
}
