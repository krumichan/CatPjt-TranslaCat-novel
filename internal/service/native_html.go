package service

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
	"unicode/utf16"

	"golang.org/x/net/html"
)

type nativeHTMLSource struct {
	sourceProvider
	origins map[string]*url.URL
	client  *http.Client
}

// novelHTMLSources は明示された媒体だけ HTML 取得先に切り替え、それ以外は元の提供元を使う構成を返す。
// origin が不正なら構成を返さずエラーにする。HTTP クライアントはリダイレクトを追跡しない。
func novelHTMLSources(base sourceProvider, syosyetu, kakuyomu string) (sourceProvider, error) {
	origins := make(map[string]*url.URL)
	for platform, address := range map[string]string{"syosyetu": syosyetu, "kakuyomu": kakuyomu} {
		u, err := endpoint(address, true)
		if err != nil {
			return nil, fmt.Errorf("invalid Novel HTML source origin for %s", platform)
		}
		if u != nil {
			origins[platform] = u
		}
	}

	// 全媒体の設定検証後にクライアントを共有する。応答先を変えず、12 秒で接続全体を打ち切る。
	return &nativeHTMLSource{sourceProvider: base, origins: origins, client: &http.Client{
		Transport: transport(), Timeout: 12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// episode は指定の媒体と検証済み回 ID から原文を取得し、解析済みタイトル・本文・前後回を返す。
// HTML 入口がない媒体は元の提供元に任せ、接続中断・取得失敗・原文なし・本文過大を区別する。
func (h *nativeHTMLSource) episode(ctx context.Context, key episode) (nativeSource, error) {
	origin := h.origins[key.platform]
	if origin == nil {
		return h.sourceProvider.episode(ctx, key)
	}

	// 共有設定を変更しないよう origin を複製して、媒体・作品・回 ID から要求のパスを構成する。
	u := *origin
	u.Path = "/" + key.novel + "/"
	if key.id != "short" {
		u.Path += key.id + "/"
	}
	if key.platform == "kakuyomu" {
		u.Path = "/works/" + key.novel + "/episodes/" + key.id
	}

	// 呼び出し元のキャンセルを HTTP 取得へ伝える。取得結果のリンクから新たな通信は行わない。
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nativeSource{}, err
	}
	req.Header.Set("Accept", "text/html")
	res, err := h.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nativeSource{}, &failure{503, "SOURCE_INTERRUPTED", true}
		}
		return nativeSource{}, &failure{502, "SOURCE_UNAVAILABLE", true}
	}
	defer res.Body.Close()

	// 応答を閉じる手続きを設定してから、本文を読む前に HTTP の結果を分類する。
	if res.StatusCode == http.StatusNotFound {
		return nativeSource{}, &failure{404, "SOURCE_NOT_FOUND", false}
	}
	if res.StatusCode != http.StatusOK {
		return nativeSource{}, &failure{502, "SOURCE_UNAVAILABLE", true}
	}

	// HTML を解析する前に本文量を制限する。
	body, err := readBounded(res.Body, 2_000_000)
	if err != nil {
		return nativeSource{}, &failure{413, "SOURCE_TOO_LARGE", false}
	}
	return parseNovelHTML(key, body)
}

// parseNovelHTML は媒体ごとの従来の選択規則でタイトル・段落・前後回を組み立てる。
// 必要な情報がないページや現在回の canonical と整合しないページは未対応として返す。
func parseNovelHTML(key episode, body []byte) (nativeSource, error) {
	bad := &failure{422, "SOURCE_PAGE_NOT_SUPPORTED", false}
	root, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return nativeSource{}, bad
	}
	kaku := key.platform == "kakuyomu"
	var result nativeSource
	var title, previous, next, kakuyomuBody *html.Node

	// 文書順に媒体固有の要素を探す。カクヨムは本文コンテナを確定してから段落を抽出する。
	var canonicalInvalid bool
	novelHTMLWalk(root, func(node *html.Node) {
		id, rel := novelHTMLAttr(node, "id"), novelHTMLAttr(node, "rel")
		if kaku {
			if node.Data == "link" && rel == "canonical" {
				ref, _ := url.Parse(novelHTMLAttr(node, "href"))
				canonicalInvalid = canonicalInvalid || ref == nil || !ref.IsAbs() || novelHTMLPageID(key, node) != key.id
			}
			if title == nil && (id == "episodeTitle" || novelHTMLClass(node, "widget-episodeTitle")) {
				title = node
			}
			if kakuyomuBody == nil && (id == "episodeBody" || novelHTMLClass(node, "widget-episodeBody")) {
				kakuyomuBody = node
			}
			if previous == nil && ((node.Data == "link" && rel == "prev") ||
				id == "contentMain-readPreviousEpisode" || id == "contentMain-readPrevEpisode") {
				previous = node
			}
			if next == nil && ((node.Data == "link" && rel == "next") || id == "contentMain-readNextEpisode") {
				next = node
			}
			return
		}
		if title == nil && (novelHTMLClass(node, "p-novel__title") || novelHTMLClass(node, "novel_subtitle")) {
			title = node
		}
		if previous == nil && novelHTMLClass(node, "c-pager__item--before") {
			previous = node
		}
		if next == nil && novelHTMLClass(node, "c-pager__item--next") {
			next = node
		}
		if node.Data == "p" && novelSyosyetuParagraph(node, id) {
			result.Paragraphs = append(result.Paragraphs, novelHTMLParagraph(node))
		}
	})

	// 今回のタイトルとページの対応を確かめてから、本文と節の表示に必要な値を確定する。
	if title == nil || canonicalInvalid {
		return nativeSource{}, bad
	}
	if kaku && kakuyomuBody != nil {
		novelHTMLWalk(kakuyomuBody, func(node *html.Node) {
			if node.Data == "p" {
				result.Paragraphs = append(result.Paragraphs, novelHTMLParagraph(node))
			}
		})
	}
	result.Title = strings.TrimSpace(novelHTMLParagraph(title).Text)
	if !kaku {
		result.Title = strings.Join(strings.Fields(result.Title), " ")
	}
	if result.Title == "" || len(result.Paragraphs) == 0 {
		return nativeSource{}, bad
	}

	// 前後のリンクは同じ作品に属することを別々に検証して、回 ID だけを公開する。
	if id := novelHTMLPageID(key, previous); id != "" {
		result.Previous = &id
	}
	if id := novelHTMLPageID(key, next); id != "" {
		result.Next = &id
	}
	return result, nil
}

// novelSyosyetuParagraph は段落が小説家になろうの本文領域に属するとき true を返す。前書き・後書きの ID と祖先要素は除外する。
func novelSyosyetuParagraph(node *html.Node, id string) bool {
	if strings.HasPrefix(id, "Lp") || strings.HasPrefix(id, "La") {
		return false
	}

	// 本文コンテナが見つかっても祖先の照合を続け、前書き・後書きの指定を優先する。
	inside := false
	for parent := node.Parent; parent != nil; parent = parent.Parent {
		if novelHTMLClass(parent, "p-novel__text--preface") || novelHTMLClass(parent, "p-novel__text--afterword") {
			return false
		}
		inside = inside || novelHTMLClass(parent, "js-novel-text") || novelHTMLAttr(parent, "id") == "novel_honbun"
	}
	return inside
}

// novelHTMLPageID は媒体の公開 URL を基準にリンクを解決し、同じ作品に属する正規の連載回 ID だけを返す。
// リンクがない場合や検証に通らない場合は空文字を返す。
func novelHTMLPageID(key episode, node *html.Node) string {
	if node == nil {
		return ""
	}

	// 相対リンク解決の基準と、作品内に収まるか判断する接頭辞を媒体ごとに用意する。
	base := &url.URL{Scheme: "https", Host: "ncode.syosetu.com", Path: "/" + key.novel + "/"}
	prefix := base.Path
	if key.platform == "kakuyomu" {
		base.Host, base.Path = "kakuyomu.jp", "/works/"+key.novel
		prefix = base.Path + "/episodes/"
	} else if key.id != "short" {
		base.Path += key.id + "/"
	}
	href := novelHTMLAttr(node, "href")
	if href == "" {
		return ""
	}

	// 作品と媒体の境界を確認した後にだけ URL の末尾を連載回 ID として検証する。
	ref, err := base.Parse(href)
	if err != nil || ref.Scheme != base.Scheme || ref.Host != base.Host ||
		ref.User != nil || ref.RawQuery != "" || !strings.HasPrefix(ref.Path, prefix) {
		return ""
	}
	id := strings.TrimSuffix(strings.TrimPrefix(ref.Path, prefix), "/")
	if strings.Contains(id, "/") || id == "short" || id == "0" {
		return ""
	}
	if ep, ok := parseEpisode(key.platform + "/" + key.novel + "/" + id); ok {
		return ep.id
	}
	return ""
}

// novelHTMLParagraph はHTML ノードから表示本文を組み立て、ルビの読みと本文上の UTF-16 範囲を返す。
func novelHTMLParagraph(node *html.Node) nativeParagraph {
	var text strings.Builder
	var ruby []nativeRuby
	offset := 0
	var appendNode func(*html.Node, bool)
	appendNode = func(node *html.Node, capture bool) {
		// テキストと改行を書き込むたびにフロント側が使う UTF-16 の位置を進める。
		if node.Type == html.TextNode || (node.Type == html.ElementNode && node.Data == "br") {
			value := node.Data
			if node.Type == html.ElementNode {
				value = "\n"
			}
			text.WriteString(value)
			offset += len(utf16.Encode([]rune(value)))
			return
		}
		if node.Type != html.ElementNode {
			return
		}
		switch node.Data {
		case "rt", "rp", "script", "style", "iframe", "object":
			return
		}

		// 親文字を先に書く。文字の範囲と文字列を取り出す位置には UTF-16 とバイトの両方が必要になる。
		isRuby := capture && node.Data == "ruby"
		start, byteStart := offset, text.Len()
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			appendNode(child, capture && !isRuby)
		}

		// ルビ範囲が空でないときだけ読みを集めて、親文字に結び付ける。
		if isRuby && start < offset {
			var reading strings.Builder
			novelHTMLWalk(node, func(child *html.Node) {
				if child.Data == "rt" {
					reading.WriteString(strings.Join(strings.Fields(novelHTMLParagraph(child).Text), " "))
				}
			})
			if reading.Len() != 0 {
				ruby = append(ruby, nativeRuby{start, offset, text.String()[byteStart:], reading.String()})
			}
		}
	}
	for child := node.FirstChild; child != nil; child = child.NextSibling {
		appendNode(child, true)
	}
	return nativeParagraph{Text: text.String(), Ruby: ruby}
}

// novelHTMLWalk はroot 以下の要素を文書順で訪れ、要素ノードごとに visit を呼ぶ。root が nil の場合は何もしない。
func novelHTMLWalk(root *html.Node, visit func(*html.Node)) {
	for node := root; node != nil; {
		if node.Type == html.ElementNode {
			visit(node)
		}

		// 子を先に訪問する。兄弟が見つかるまで親を辿るときも root の外には出ない。
		if node.FirstChild != nil {
			node = node.FirstChild
			continue
		}
		for node != root && node.NextSibling == nil {
			node = node.Parent
		}
		if node == root {
			break
		}
		node = node.NextSibling
	}
}

// novelHTMLAttr は属性が存在しない場合に空値を返す。
func novelHTMLAttr(node *html.Node, key string) string {
	for _, attr := range node.Attr {
		if attr.Key == key {
			return attr.Val
		}
	}
	return ""
}

// novelHTMLClass は部分一致を避け、class 属性をトークンで比較する。
func novelHTMLClass(node *html.Node, key string) bool {
	for _, class := range strings.Fields(novelHTMLAttr(node, "class")) {
		if class == key {
			return true
		}
	}
	return false
}
