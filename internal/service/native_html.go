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

// novelHTMLSources はプラットフォームごとに明示された原文 HTTP 入口を差し替える。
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
	return &nativeHTMLSource{sourceProvider: base, origins: origins, client: &http.Client{
		Transport: transport(), Timeout: 12 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

// episode は固定した origin と検証済み回 ID だけを接続に使い、HTML のリンクはメタデータとして扱う。
func (h *nativeHTMLSource) episode(ctx context.Context, key episode) (nativeSource, error) {
	origin := h.origins[key.platform]
	if origin == nil {
		return h.sourceProvider.episode(ctx, key)
	}
	u := *origin
	u.Path = "/" + key.novel + "/"
	if key.id != "short" {
		u.Path += key.id + "/"
	}
	if key.platform == "kakuyomu" {
		u.Path = "/works/" + key.novel + "/episodes/" + key.id
	}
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
	if res.StatusCode == http.StatusNotFound {
		return nativeSource{}, &failure{404, "SOURCE_NOT_FOUND", false}
	}
	if res.StatusCode != http.StatusOK {
		return nativeSource{}, &failure{502, "SOURCE_UNAVAILABLE", true}
	}
	body, err := readBounded(res.Body, 2_000_000)
	if err != nil {
		return nativeSource{}, &failure{413, "SOURCE_TOO_LARGE", false}
	}
	return parseNovelHTML(key, body)
}

// parseNovelHTML は Spring が選んだ本文・ページリンクだけを採用し、版計算を共通分節器へ委譲する。
func parseNovelHTML(key episode, body []byte) (nativeSource, error) {
	bad := &failure{422, "SOURCE_PAGE_NOT_SUPPORTED", false}
	root, err := html.Parse(bytes.NewReader(body))
	if err != nil {
		return nativeSource{}, bad
	}
	kaku := key.platform == "kakuyomu"
	var result nativeSource
	var title, previous, next, kakuyomuBody *html.Node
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
			if previous == nil && ((node.Data == "link" && rel == "prev") || id == "contentMain-readPreviousEpisode" || id == "contentMain-readPrevEpisode") {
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
	if id := novelHTMLPageID(key, previous); id != "" {
		result.Previous = &id
	}
	if id := novelHTMLPageID(key, next); id != "" {
		result.Next = &id
	}
	return result, nil
}

// novelSyosyetuParagraph は本文候補から前書き・後書きの段落を除外する。
func novelSyosyetuParagraph(node *html.Node, id string) bool {
	if strings.HasPrefix(id, "Lp") || strings.HasPrefix(id, "La") {
		return false
	}
	inside := false
	for parent := node.Parent; parent != nil; parent = parent.Parent {
		if novelHTMLClass(parent, "p-novel__text--preface") || novelHTMLClass(parent, "p-novel__text--afterword") {
			return false
		}
		inside = inside || novelHTMLClass(parent, "js-novel-text") || novelHTMLAttr(parent, "id") == "novel_honbun"
	}
	return inside
}

// novelHTMLPageID は元の公開 URL の規則でリンクを検証し、同じ作品の回 ID だけを返す。
func novelHTMLPageID(key episode, node *html.Node) string {
	if node == nil {
		return ""
	}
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
	ref, err := base.Parse(href)
	if err != nil || ref.Scheme != base.Scheme || ref.Host != base.Host || ref.User != nil || ref.RawQuery != "" || !strings.HasPrefix(ref.Path, prefix) {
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

// novelHTMLParagraph は rt/rp を本文から外し、UTF-16 Ruby 範囲を段落上に記録する。
func novelHTMLParagraph(node *html.Node) nativeParagraph {
	var text strings.Builder
	var ruby []nativeRuby
	offset := 0
	var appendNode func(*html.Node, bool)
	appendNode = func(node *html.Node, capture bool) {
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
		isRuby := capture && node.Data == "ruby"
		start, byteStart := offset, text.Len()
		for child := node.FirstChild; child != nil; child = child.NextSibling {
			appendNode(child, capture && !isRuby)
		}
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

// novelHTMLWalk は CSS の選択順と同じ文書順で要素を訪問する。
func novelHTMLWalk(root *html.Node, visit func(*html.Node)) {
	for node := root; node != nil; {
		if node.Type == html.ElementNode {
			visit(node)
		}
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
