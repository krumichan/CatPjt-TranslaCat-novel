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

	"translacat/novel/internal/service"
)

// main は設定済みの依存先を使って HTTP サービスを起動する。
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx); err != nil {
		log.Fatal(err)
	}
}

// run は接続を停止した後、処理中のリクエストに終了時間を与える。
func run(ctx context.Context) error {
	config := service.Config{
		BEURL:          os.Getenv("NOVEL_COMPAT_BE_URL"),
		InternalURL:    os.Getenv("NOVEL_COMPAT_INTERNAL_URL"),
		TTSOrigin:      os.Getenv("NOVEL_SHARED_TTS_URL"),
		TTSToken:       os.Getenv("NOVEL_SHARED_TTS_TOKEN"),
		FFmpegPath:     os.Getenv("NOVEL_FFMPEG_PATH"),
		InternalSecret: os.Getenv("NOVEL_INTERNAL_JWT_SECRET_BASE64"),
	}
	nativeMode := os.Getenv("NOVEL_NATIVE_ENABLED") == "true"
	dsn := os.Getenv("NOVEL_DATABASE_DSN")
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
				TranslationURL: os.Getenv("NOVEL_NATIVE_TRANSLATION_URL"), TranslationToken: os.Getenv("NOVEL_NATIVE_TRANSLATION_TOKEN"),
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
			config.Glossaries = service.SQLGlossary{DB: db}
		}
	}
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

// openDatabase は Novel 専用 MySQL/TiDB 接続を準備する。起動時に DDL を実行しない。
func openDatabase(dsn string) (*sql.DB, error) {
	config, err := mysql.ParseDSN(dsn)
	if err != nil || config.DBName == "" {
		return nil, errors.New("NOVEL_DATABASE_DSN must name a Novel database")
	}
	config.Timeout = 2 * time.Second
	config.ReadTimeout = 3 * time.Second
	config.WriteTimeout = 3 * time.Second
	connector, err := mysql.NewConnector(config)
	if err != nil {
		return nil, errors.New("NOVEL_DATABASE_DSN has an invalid connector configuration")
	}
	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(12)
	db.SetMaxIdleConns(4)
	db.SetConnMaxLifetime(5 * time.Minute)
	return db, nil
}
