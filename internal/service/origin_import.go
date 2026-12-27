package service

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"io"
	"sort"
	"strings"
	"unicode/utf8"
)

var errOriginInput = errors.New("invalid or conflicting original title")

// ImportOriginTitles は承認済みの公開原題だけを専用 DB へ一括登録する。
// Core への接続や本文の取得は行わない。入力不正・既存値との競合では全件を取り消す。
func ImportOriginTitles(ctx context.Context, db *sql.DB, input io.Reader) error {
	titles, err := originBatch(input)
	if err != nil {
		return err
	}

	// 並行する目次更新と同じキーの書き込みを直列化する。作業者は移行中の収集を止める。
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	var schema string
	if err := tx.QueryRowContext(ctx, "SELECT DATABASE()").Scan(&schema); err != nil {
		return err
	}
	if schema != "translacat_novel" && schema != "novel_go_native_test" {
		return errOriginInput
	}

	// 一定の順序でロックする。途中で不一致があれば先行した INSERT も確定しない。
	keys := make([]string, 0, len(titles))
	for key := range titles {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		if err := insertOrigin(ctx, tx, key, titles[key]); err != nil {
			return err
		}
	}
	return tx.Commit()
}

// originBatch は Core の公開列だけを許す。個人履歴や本文の列を含む入力を拒否する。
func originBatch(input io.Reader) (map[string]string, error) {
	const limit = 4 << 20
	data, err := io.ReadAll(io.LimitReader(input, limit+1))
	if err != nil || len(data) > limit || !utf8.Valid(data) || bytes.IndexByte(data, 0) >= 0 {
		return nil, errOriginInput
	}
	rows := csv.NewReader(bytes.NewReader(data))
	rows.FieldsPerRecord = 5
	header, err := rows.Read()
	if err != nil || [5]string(header) != [5]string{"site", "work_id", "episode_id", "work_name", "episode_name"} {
		return nil, errOriginInput
	}

	// 同一作品の複数の回は同じ原題だけを許す。表記の異なる同一キーも競合判定に含める。
	out := make(map[string]string)
	for count := 0; ; count++ {
		row, err := rows.Read()
		if err == io.EOF && count > 0 {
			return out, nil
		}
		if err != nil || count >= 4096 || (row[0] != "KAKUYOMU" && row[0] != "SYOSETU") {
			return nil, errOriginInput
		}
		source := strings.Join(row[:3], "/")
		ep, valid := parseEpisode(source)
		work, chapter := strings.TrimSpace(row[3]), strings.TrimSpace(row[4])
		if !valid || len(source) > 80 || work == "" || len(work) > 4096 || len(chapter) > 4096 ||
			(ep.id == "short" && chapter != "" && chapter != work) {
			return nil, errOriginInput
		}
		workKey := ep.platform + ":" + ep.novel
		if previous := out[workKey]; previous != "" && previous != work {
			return nil, errOriginInput
		}
		out[workKey] = work
		if ep.id != "short" && chapter != "" {
			if previous := out[ep.sourceKey()]; previous != "" && previous != chapter {
				return nil, errOriginInput
			}
			out[ep.sourceKey()] = chapter
		}
	}
}

// insertOrigin は新しい目次と保存済み本文の題名を上書きしない。旧値の取得時刻は最小値とする。
func insertOrigin(ctx context.Context, tx *sql.Tx, key, title string) error {
	var previous string
	err := tx.QueryRowContext(ctx, "SELECT title FROM novel_go_origin_title WHERE origin_key=? FOR UPDATE", key).Scan(&previous)
	if err == nil {
		if previous != title {
			return errOriginInput
		}
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		return err
	}

	// 索引未登録の回では現在の本文が表示元である。相違を隠す索引を新設しない。
	isEpisode := strings.Count(key, ":") == 2
	if isEpisode || strings.HasPrefix(key, "syosyetu:") {
		source := key
		if !isEpisode {
			// 単編では回の題名が作品欄の補完に使われるため、そちらも検査する。
			source += ":short"
			err = tx.QueryRowContext(ctx, "SELECT title FROM novel_go_origin_title WHERE origin_key=? FOR UPDATE", source).Scan(&previous)
			if err != nil && !errors.Is(err, sql.ErrNoRows) {
				return err
			}
			if previous != "" && previous != title {
				return errOriginInput
			}
		}
		err = tx.QueryRowContext(ctx, `SELECT COALESCE(JSON_UNQUOTE(JSON_EXTRACT(source_json,'$.title')),'')
			FROM novel_go_source_current WHERE source_key=? FOR UPDATE`, source).Scan(&previous)
		if err != nil && !errors.Is(err, sql.ErrNoRows) {
			return err
		}
		if previous != "" {
			if previous != title {
				return errOriginInput
			}
			if isEpisode {
				return nil
			}
		}
	}
	_, err = tx.ExecContext(ctx, "INSERT INTO novel_go_origin_title(origin_key,title,fetched_at) VALUES(?,?,0)", key, title)
	return err
}
