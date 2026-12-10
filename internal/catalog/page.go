// Package catalog は翻訳可能な作品カード、入力制限と旧保存形式を定義する。
package catalog

import (
	"bytes"
	"encoding/json"
	"strings"
	"unicode/utf16"
)

// Card は Core が返した作品情報と翻訳対象の項目を保持する。
type Card struct {
	ID       string `json:"identifier"`
	Rank     int    `json:"rank"`
	Position int    `json:"sourcePosition"`
	Title    string `json:"title"`
	Author   string `json:"author"`
	Synopsis string `json:"synopsis"`
	Status   string `json:"statusText"`
	Genre    string `json:"genreText"`
	Short    bool   `json:"isShortStory"`
}

// Page は取得した作品一覧と元サービスのページ情報を保持する。
type Page struct {
	Cards   []Card          `json:"cards"`
	Page    json.RawMessage `json:"pageInfo"`
	FetchMS int64           `json:"sourceFetchMs"`
}

// ValidatePage は対象サイトの作品 ID、重複、順位、ページと文字数の上限を確認する。
// ページ情報が空なら空の JSON オブジェクトへ正規化する。カードが制約に違反した場合は false を返す。
func ValidatePage(page *Page, validID func(string) bool) bool {
	if page.Cards == nil ||
		len(page.Cards) > 50 ||
		page.FetchMS < 0 ||
		(len(page.Page) != 0 && page.Page[0] != '{' && string(page.Page) != "null") {
		return false
	}
	if len(page.Page) == 0 || string(page.Page) == "null" {
		page.Page = json.RawMessage(`{}`)
	}

	// ページ情報をそろえた後、各カードの制約とページ全体の文字数制約を同じ走査で確認する。
	seen := map[string]bool{}
	total := 0
	for _, card := range page.Cards {
		if !validID(card.ID) ||
			seen[card.ID] ||
			card.Rank < 0 ||
			card.Position < 0 ||
			card.Position > 49 ||
			strings.TrimSpace(card.Title) == "" ||
			UTF16Length(card.Title) > 1000 ||
			UTF16Length(card.Author) > 500 ||
			UTF16Length(card.Synopsis) > 12000 ||
			UTF16Length(card.Status) > 500 ||
			UTF16Length(card.Genre) > 500 {
			return false
		}
		seen[card.ID] = true
		total += UTF16Length(card.Title) + UTF16Length(card.Author) + UTF16Length(card.Synopsis)
	}
	return total <= 90000
}

// UTF16Length は Java の文字数制限と同じコード単位を返す。
func UTF16Length(text string) int {
	return len(utf16.Encode([]rune(text)))
}

// Marshal は旧 BE の保存形式と照合できるように、HTML 文字をエスケープせず、末尾改行を含めない JSON を返す。
// エンコード失敗時はエラーを返し、呼び出し側はハッシュや保存に結果を使わない。
func Marshal(value any) ([]byte, error) {
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	encoder.SetEscapeHTML(false)
	err := encoder.Encode(value)
	return bytes.TrimSuffix(body.Bytes(), []byte("\n")), err
}

// TextFields は翻訳対象の Java SourceCard.text と同じ四つのフィールドを返す。
func (c Card) TextFields() map[string]string {
	return map[string]string{"title": c.Title, "author": c.Author, "synopsis": c.Synopsis, "statusText": c.Status}
}
