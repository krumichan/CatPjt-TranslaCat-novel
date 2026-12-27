// Package main は Novel の独立 HTTP プロセスと実行時アダプターを構成する。
package main

import (
	"context"
	"database/sql"
	"errors"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/go-sql-driver/mysql"

	"translacat/novel/internal/adapters/mysqlglossary"
	"translacat/novel/internal/service"
)

// main はプロセスの割り込みを終了要求として HTTP サービスに伝える。
// 起動または終了処理に失敗したときはエラーをログに記録し、失敗コードで終了する。
func main() {
	// 依存先を開く前に終了シグナルを監視する。サービスと同じコンテキストを最後まで使う。
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

// run は互換または独立モードの設定を検証して HTTP サービスを起動する。
// ctx の取り消しで待ち受けを閉じ、処理中の要求を待つ時間を 10 秒に限る。
// 依存先の構成、待ち受け、または終了処理に失敗した場合はそのエラーを返す。
func run(ctx context.Context) error {
	config := service.Config{
		BEURL:          os.Getenv("NOVEL_COMPAT_BE_URL"),
		InternalURL:    os.Getenv("NOVEL_COMPAT_INTERNAL_URL"),
		TTSOrigin:      os.Getenv("NOVEL_SHARED_TTS_URL"),
		TTSToken:       os.Getenv("NOVEL_SHARED_TTS_TOKEN"),
		FFmpegPath:     os.Getenv("NOVEL_FFMPEG_PATH"),
		InternalSecret: os.Getenv("NOVEL_INTERNAL_JWT_SECRET_BASE64"),
	}

	// 独立モードでは DB を必須とする。依存先が足りない状態で HTTP を公開しない。
	nativeMode := os.Getenv("NOVEL_NATIVE_ENABLED") == "true"
	dsn := os.Getenv("NOVEL_DATABASE_DSN")
	// 承認済みの原題投影専用。通常起動時にデータを移さず、処理後は HTTP を開かず終了する。
	if len(os.Args) == 2 && os.Args[1] == "import-origin-titles" {
		if !nativeMode || dsn == "" {
			return errors.New("title import requires native Novel")
		}
		db, err := openDatabase(dsn)
		if err != nil {
			return err
		}
		defer db.Close()

		// 入力値と DB エラーの内容は運用ログへ出さない。
		if err := service.ImportOriginTitles(ctx, db, os.Stdin); err != nil {
			return errors.New("title import unconfirmed: verify input and database before retry")
		}
		return nil
	}
	if nativeMode && dsn == "" {
		return errors.New("NOVEL_NATIVE_ENABLED requires NOVEL_DATABASE_DSN")
	}
	if dsn != "" {
		db, err := openDatabase(dsn)
		if err != nil {
			return err
		}
		defer db.Close()
		if nativeMode {
			config.Native = &service.NativeConfig{
				DB: db, SourceURL: os.Getenv("NOVEL_NATIVE_SOURCE_URL"), SourceToken: os.Getenv("NOVEL_NATIVE_SOURCE_TOKEN"),
				TranslationMode: os.Getenv("NOVEL_NATIVE_TRANSLATION_MODE"),
				TranslationURL:  os.Getenv("NOVEL_NATIVE_TRANSLATION_URL"), TranslationToken: os.Getenv("NOVEL_NATIVE_TRANSLATION_TOKEN"),
				TranslationModel: os.Getenv("NOVEL_NATIVE_TRANSLATION_MODEL"), TranslationFingerprint: os.Getenv("NOVEL_NATIVE_TRANSLATION_FINGERPRINT"),
				ObjectDirectory: os.Getenv("NOVEL_NATIVE_OBJECT_DIR"),
				SyosyetuHTML:    os.Getenv("NOVEL_NATIVE_SYOSYETU_HTML_ORIGIN"), KakuyomuHTML: os.Getenv("NOVEL_NATIVE_KAKUYOMU_HTML_ORIGIN"),
				RubyURL: os.Getenv("NOVEL_NATIVE_RUBY_URL"), RubyToken: os.Getenv("NOVEL_NATIVE_RUBY_TOKEN"),
				WAVURL: os.Getenv("NOVEL_NATIVE_WAV_URL"), WAVToken: os.Getenv("NOVEL_NATIVE_WAV_TOKEN"),
				AccountDeletionToken: os.Getenv("NOVEL_NATIVE_ACCOUNT_DELETION_TOKEN"),
			}
			if origin := os.Getenv("NOVEL_NATIVE_S3_ENDPOINT"); origin != "" {
				config.Native.S3 = &service.NovelS3Config{
					Endpoint: origin, Bucket: os.Getenv("NOVEL_NATIVE_S3_BUCKET"), Region: os.Getenv("NOVEL_NATIVE_S3_REGION"),
					AccessKey: os.Getenv("NOVEL_NATIVE_S3_ACCESS_KEY"), SecretKey: os.Getenv("NOVEL_NATIVE_S3_SECRET_KEY"),
				}
			}
		} else {
			config.Glossaries = mysqlglossary.Reader{DB: db}
		}
	}

	// 依存と公開経路を確定してからリスナーを作り、無効な構成で接続を受けないようにする。
	app, err := service.New(ctx, config)
	if err != nil {
		return err
	}
	address := os.Getenv("NOVEL_HTTP_ADDR")
	if address == "" {
		address = "127.0.0.1:8094"
	}
	server := &http.Server{
		Addr: address, Handler: app, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, WriteTimeout: 4 * time.Minute, IdleTimeout: time.Minute,
	}

	// 新規接続を止め、進行中のリクエストを上限時間まで待つ。
	finished := make(chan error, 1)
	go func() { finished <- server.ListenAndServe() }()
	select {
	case err := <-finished:
		return err
	case <-ctx.Done():
	}

	// 元の ctx は取り消し済みなので、進行中の要求を待つ時間専用のコンテキストを作る。
	shutdown, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := server.Shutdown(shutdown); err != nil {
		return err
	}
	if err := <-finished; !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// openDatabase は専用 DB 名がある DSN を検証し、タイムアウトとサイズを制限したプールを返す。
// 呼び出し元はプールを閉じる。ここでは接続確認や DDL の適用は行わない。
func openDatabase(dsn string) (*sql.DB, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return nil, errors.New("NOVEL_DATABASE_DSN must name a Novel database")
	}

	// コネクターの構築より先に時間制限を設定し、実接続が未設定の既定値を使わないようにする。
	config.Timeout = 2 * time.Second
	config.ReadTimeout = 3 * time.Second
	config.WriteTimeout = 3 * time.Second
	// OCI の専用証明書が指定された場合は接続前に信頼設定を確認する。
	if err := configureOCITLS(config); err != nil {
		return nil, err
	}

	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, errors.New("NOVEL_DATABASE_DSN has an invalid connector configuration")
	}

	// コネクターをプールとして公開し、同時に保持する接続数と寿命を設定する。
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	return db, nil
}
