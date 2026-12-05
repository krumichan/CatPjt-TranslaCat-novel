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
	var material strings.Builder
	material.WriteString(ep.sourceKey() + "|" + policy)
	for _, paragraph := range paragraphs {
		fmt.Fprintf(&material, "|%d:%s", len(utf16.Encode([]rune(paragraph.Text))), paragraph.Text)
	}
	for index, paragraph := range paragraphs {
		for _, ruby := range paragraph.Ruby {
			fmt.Fprintf(&material, "|%d:%d:%d:%d:%s", index, ruby.Start, ruby.End,
				len(utf16.Encode([]rune(ruby.Reading))), ruby.Reading)
		}
	}
	return hash(material.String())
}

// segmentNativeSource は正規化された段落と Ruby 入力から Go が revision・区間を確定する。
func segmentNativeSource(ep episode, source *nativeSource) bool {
	if len(source.Paragraphs) == 0 {
		return true
	}
	if len(source.Paragraphs) > 3000 || len(source.Segments) != 0 {
		return false
	}
	if source.Segmentation == "" {
		source.Segmentation = springLegacySegmentation
	}
	if source.Segmentation != springLegacySegmentation && source.Segmentation != springQuoteSegmentation {
		return false
	}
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
	source.Paragraphs = nil
	return true
}

// nativeRubyValid は Java と同じ UTF-16 範囲、原文、読みによる Ruby 契約を検証する。
func nativeRubyValid(text []uint16, rubies []nativeRuby) bool {
	prior := 0
	for _, ruby := range rubies {
		if ruby.Start < prior || ruby.End <= ruby.Start || ruby.End > len(text) || ruby.End-ruby.Start > 1500 ||
			len(utf16.Encode([]rune(ruby.Reading))) > 500 || storyLength(ruby.Reading) == 0 ||
			string(utf16.Decode(text[ruby.Start:ruby.End])) != ruby.Text {
			return false
		}
		prior = ruby.End
	}
	return true
}

// nativeSegmentBoundary は Java の旧句読点境界と quote-v2 の引用境界を維持する。
func nativeSegmentBoundary(text []uint16, start int, policy string) int {
	limit := min(len(text), start+1500)
	if limit < len(text) && text[limit-1] >= 0xd800 && text[limit-1] <= 0xdbff {
		limit--
	}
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

// nativeQuoteBoundary は長さや Ruby で途中分割した後も、段落先頭の引用状態を再構成する。
func nativeQuoteBoundary(text []uint16, start, limit int) int {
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
		if i < start || len(closings) > 0 {
			continue
		}
		if closed {
			next := i + 1
			for next < len(text) && javaWhitespace(rune(text[next])) {
				next++
			}
			if next < len(text) && strings.ContainsRune("「『“‘", rune(text[next])) {
				return i + 1
			}
		}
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
