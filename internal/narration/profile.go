// Package narration は音声プロファイル、断片化と公開メディアの検証を所有する。
package narration

import "unicode/utf8"

// SharedVoice は既存共有 Opus の二つのプロファイルだけを受け入れる。
func SharedVoice(voice string) bool {
	return voice == "qwen-prepared-01" || voice == "qwen-prepared-02"
}

// SpeechChunks は Java の 1200 UTF-8 バイト単位をコードポイント境界で再現する。
func SpeechChunks(text string) []string {
	var chunks []string
	start, used := 0, 0
	for offset, r := range text {
		size := utf8.RuneLen(r)

		// 次の文字を入れる前に分ける。UTF-8 の途中で切断せず、前の区間には上限内の文字だけを残す。
		if used+size > 1200 {
			chunks = append(chunks, text[start:offset])
			start, used = offset, 0
		}
		used += size
	}
	return append(chunks, text[start:])
}
