package service

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf16"
)

type novelRubyLine struct {
	ID   string       `json:"id"`
	Text string       `json:"rawJa,omitempty"`
	Ruby []nativeRuby `json:"rubyTokens,omitempty"`
}

// displayedSource は原文を変更せず、表示専用の Sudachi 互換境界から取得した発音を合成する。
func (n *nativeNovel) displayedSource(ctx context.Context, source nativeSource) nativeSource {
	if n.ruby == nil {
		return source
	}
	items := make([]novelRubyLine, 0, len(source.Segments)+1)
	items = append(items, novelRubyLine{ID: "title", Text: source.Title})
	for _, segment := range source.Segments {
		if storyLength(segment.Plain) != 0 {
			items = append(items, novelRubyLine{ID: segment.ID, Text: segment.Plain, Ruby: segment.Ruby})
		}
	}
	var output struct {
		Items []novelRubyLine `json:"items"`
	}
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	input := map[string]any{"revision": source.Revision, "items": items}
	if err := n.ruby.call(deadline, http.MethodPost, "/v1/novel-ruby", nil, input, &output); err != nil || len(output.Items) > len(items) {
		return source
	}
	byID := make(map[string][]nativeRuby, len(output.Items))
	for _, item := range output.Items {
		if _, duplicate := byID[item.ID]; duplicate {
			return source
		}
		byID[item.ID] = item.Ruby
	}

	// cache と identity の材料は元のまま返せるよう、区間 slice を表示用に複製する。
	source.Segments = slices.Clone(source.Segments)
	for index := range source.Segments {
		segment := &source.Segments[index]
		segment.Ruby = mergeNovelRuby(segment.Plain, segment.Ruby, byID[segment.ID])
	}
	if source.DisplayTitle == "" {
		source.DisplayTitle = novelRubyMarkup(source.Title, mergeNovelRuby(source.Title, nil, byID["title"]))
	}
	return source
}

// mergeNovelRuby は発音の UTF-16 整合性を確認し、出典の ruby と重なった生成候補を落とす。
func mergeNovelRuby(raw string, authored, generated []nativeRuby) []nativeRuby {
	if len(generated) == 0 || len(generated)+len(authored) > 5000 || !nativeRubyValid(utf16.Encode([]rune(raw)), generated) {
		return authored
	}
	merged := make([]nativeRuby, 0, len(authored)+len(generated))
	pos := 0
	for _, candidate := range generated {
		for pos < len(authored) && authored[pos].End <= candidate.Start {
			merged = append(merged, authored[pos])
			pos++
		}
		if pos == len(authored) || candidate.End <= authored[pos].Start {
			merged = append(merged, candidate)
		}
	}
	return append(merged, authored[pos:]...)
}

var novelRubyEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// novelRubyMarkup は raw と発音を別々に escape し、生成された ruby と外部 HTML を混ぜない。
func novelRubyMarkup(raw string, tokens []nativeRuby) string {
	text := utf16.Encode([]rune(raw))
	var out strings.Builder
	start := 0
	for _, token := range tokens {
		out.WriteString(novelRubyEscaper.Replace(string(utf16.Decode(text[start:token.Start]))))
		out.WriteString("<ruby>" + novelRubyEscaper.Replace(token.Text) + "<rt>" + novelRubyEscaper.Replace(token.Reading) + "</rt></ruby>")
		start = token.End
	}
	out.WriteString(novelRubyEscaper.Replace(string(utf16.Decode(text[start:]))))
	if catalogUTF16(out.String()) > 100_000 {
		return novelRubyEscaper.Replace(raw)
	}
	return out.String()
}
