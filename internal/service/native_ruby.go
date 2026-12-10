package service

import (
	"context"
	"net/http"
	"slices"
	"strings"
	"time"
	"translacat/novel/internal/catalog"
	"unicode/utf16"
)

type novelRubyLine struct {
	ID   string       `json:"id"`
	Text string       `json:"rawJa,omitempty"`
	Ruby []nativeRuby `json:"rubyTokens,omitempty"`
}

// displayedSource は原文の識別子と内容を保ったまま、表示用の読みを合成して返す。
// ctx のキャンセルを引き継ぎ、辞書サービスの未設定、通信失敗、不整合な応答では原文をそのまま返す。
func (n *nativeNovel) displayedSource(ctx context.Context, source nativeSource) nativeSource {
	if n.ruby == nil {
		return source
	}

	// 応答を元の区間に対応付けられるよう、タイトルと本文を別 ID で送る。空の本文は問い合わせない。
	items := make([]novelRubyLine, 0, len(source.Segments)+1)
	items = append(items, novelRubyLine{ID: "title", Text: source.Title})
	for _, segment := range source.Segments {
		if storyLength(segment.Plain) != 0 {
			items = append(items, novelRubyLine{ID: segment.ID, Text: segment.Plain, Ruby: segment.Ruby})
		}
	}

	// 外部辞書の待ち時間を読み取り要求の中で制限する。読みを足せない場合も本文は表示できる。
	var output struct {
		Items []novelRubyLine `json:"items"`
	}
	deadline, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	input := map[string]any{"revision": source.Revision, "items": items}
	if err := n.ruby.call(deadline, http.MethodPost, "/v1/novel-ruby", nil, input, &output); err != nil ||
		len(output.Items) > len(items) {
		return source
	}

	// 区間を書き換える前に重複 ID を拒否し、応答の順序に依存しない索引を作る。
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

// mergeNovelRuby は raw を基準にした UTF-16 の読みを開始位置順で返す。
// 不正な生成結果はまとめて捨て、生成候補が出典の読みと重なる場合は出典を優先する。
func mergeNovelRuby(raw string, authored, generated []nativeRuby) []nativeRuby {
	if len(generated) == 0 ||
		len(generated)+len(authored) > 5000 ||
		!nativeRubyValid(utf16.Encode([]rune(raw)), generated) {
		return authored
	}

	// 各候補より前に終わる出典の読みを先に移す。次の出典の読みをまたぐ候補は入れない。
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

	// 最後の候補より後ろにある出典の読みも残す。
	return append(merged, authored[pos:]...)
}

var novelRubyEscaper = strings.NewReplacer("&", "&amp;", "<", "&lt;", ">", "&gt;")

// novelRubyMarkup は raw の表示用 HTML を返す。tokens は raw に対して検証済みで、範囲が昇順で重複しないこと。
// 出力が上限を超える場合は、エスケープした原文だけを返す。
func novelRubyMarkup(raw string, tokens []nativeRuby) string {
	// オフセットを UTF-16 で解釈する。ruby のタグだけを生成し、本文と読みは個別にエスケープする。
	text := utf16.Encode([]rune(raw))
	var out strings.Builder
	start := 0
	for _, token := range tokens {
		out.WriteString(novelRubyEscaper.Replace(string(utf16.Decode(text[start:token.Start]))))
		out.WriteString("<ruby>" + novelRubyEscaper.Replace(token.Text) + "<rt>" + novelRubyEscaper.Replace(token.Reading) + "</rt></ruby>")
		start = token.End
	}
	out.WriteString(novelRubyEscaper.Replace(string(utf16.Decode(text[start:]))))

	// タグとエスケープを足した後で、クライアントに返す実際の文字数を判定する。
	if catalog.UTF16Length(out.String()) > 100_000 {
		return novelRubyEscaper.Replace(raw)
	}
	return out.String()
}
