package service

import (
	"context"
	"database/sql"
	"encoding/json"
	"strings"

	"github.com/gin-gonic/gin"
)

type originTitles struct {
	Work    string `json:"work"`
	Episode string `json:"episode"`
}

type originalTitle struct {
	Raw   string `json:"rawJa"`
	Plain string `json:"ja"`
}

// japanese は翻訳文を使わず、原文が省略された旧形式だけ ja を採用する。
func (title originalTitle) japanese() string {
	if raw := strings.TrimSpace(title.Raw); raw != "" {
		return raw
	}
	return strings.TrimSpace(title.Plain)
}

// indexOriginTitles は取得済みの作品ページの原題だけを目次保存と同じ取引に含める。
// 新しいページが先に到着した場合、その題名を古い取得結果で戻さない。
func indexOriginTitles(ctx context.Context, tx *sql.Tx, route string, data []byte, fetched int64) error {
	path := strings.Split(strings.TrimPrefix(route, "/"), "/")
	if len(path) != 3 || path[1] != "novels" {
		return nil
	}
	var page struct {
		Title    originalTitle `json:"title"`
		Episodes []struct {
			ID    string        `json:"identifier"`
			Title originalTitle `json:"title"`
		} `json:"episodes"`
	}
	if json.Unmarshal(data, &page) != nil {
		return nil
	}

	// ID は文字列のまま旧キーに正規化し、本文やルビの取得は行わない。
	work := path[0] + ":" + path[2]
	values := make([]any, 0, 3*(len(page.Episodes)+1))
	if title := page.Title.japanese(); title != "" {
		values = append(values, work, title, fetched)
	}
	for _, row := range page.Episodes {
		ep, ok := parseEpisode(path[0] + "/" + path[2] + "/" + row.ID)
		if title := row.Title.japanese(); ok && title != "" {
			values = append(values, ep.sourceKey(), title, fetched)
		}
	}

	// 大きな目次はバインド数を制限する。全ページの再走査は不要。
	for len(values) > 0 {
		size := min(len(values), 600)
		query := "INSERT INTO novel_go_origin_title(origin_key,title,fetched_at) VALUES " +
			strings.TrimSuffix(strings.Repeat("(?,?,?),", size/3), ",") +
			` ON DUPLICATE KEY UPDATE title=IF(VALUES(fetched_at)>fetched_at,VALUES(title),title),
			fetched_at=GREATEST(fetched_at,VALUES(fetched_at))`
		if _, err := tx.ExecContext(ctx, query, values[:size]...); err != nil {
			return err
		}
		values = values[size:]
	}
	return nil
}

// originsRoute は管理者 JWT で認証した一ページだけを扱い、元の表記を応答キーに保つ。
func (n *nativeNovel) originsRoute(c *gin.Context) {
	var sources []string
	if err := bindNative(c, &sources, 8192); err != nil {
		nativeRouteResult(c, false, nil, err)
		return
	}
	if sources == nil || len(sources) > 30 {
		nativeRouteResult(c, false, nil, &failure{400, "NOVEL_REQUEST_INVALID", false})
		return
	}

	// 未登録の題名は空文字のまま Core に返す。個人履歴はこのサービスから参照しない。
	result, err := n.originTitles(c.Request.Context(), sources)
	nativeRouteResult(c, false, result, err)
}

// originTitles はページ内の作品・回を一括照会し、目次未取得の回には原文の題名を補う。
func (n *nativeNovel) originTitles(ctx context.Context, sources []string) (map[string]originTitles, error) {
	out := make(map[string]originTitles)
	var rowsSQL []string
	var args []any
	for _, source := range sources {
		ep, ok := parseEpisode(source)
		if _, seen := out[source]; seen || !ok || len(source) > 80 {
			continue
		}
		out[source] = originTitles{}
		rowsSQL = append(rowsSQL, "SELECT ? AS src, ? AS work_id, ? AS episode_id, ? AS is_short")
		args = append(args, source, ep.platform+":"+ep.novel, ep.sourceKey(), ep.id == "short")
	}
	if len(args) == 0 {
		return out, nil
	}

	// SQL は固定形のみで構成する。本文全体を転送せず、単編の題名は作品欄にだけ返す。
	rows, err := n.db.QueryContext(ctx, `SELECT r.src, COALESCE(w.title,''), COALESCE(e.title,
		JSON_UNQUOTE(JSON_EXTRACT(s.source_json,'$.title')),''), r.is_short
		FROM (`+strings.Join(rowsSQL, " UNION ALL ")+`) r
		LEFT JOIN novel_go_origin_title w ON w.origin_key=r.work_id
		LEFT JOIN novel_go_origin_title e ON e.origin_key=r.episode_id
		LEFT JOIN novel_go_source_current s ON s.source_key=r.episode_id`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var source string
		var pair originTitles
		var short bool
		if err = rows.Scan(&source, &pair.Work, &pair.Episode, &short); err != nil {
			return nil, err
		}
		if short {
			if pair.Work == "" {
				pair.Work = pair.Episode
			}
			pair.Episode = ""
		}
		out[source] = pair
	}
	return out, rows.Err()
}
