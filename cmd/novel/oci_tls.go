package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"os"

	"github.com/go-sql-driver/mysql"
)

// configureOCITLS は専用 CA とサーバー証明書の SHA-256 が指定された接続だけに適用する。
// 設定が不完全な場合や平文へのフォールバックを許す場合は接続前に拒否する。
func configureOCITLS(cfg *mysql.Config) error {
	path, hasCA := os.LookupEnv("OCI_MYSQL_CA_FILE")
	fingerprint, hasPin := os.LookupEnv("OCI_MYSQL_LEAF_SHA256")
	if !hasCA && !hasPin {
		return nil
	}
	if path == "" || cfg.Net != "tcp" || cfg.TLSConfig != "true" || cfg.AllowFallbackToPlaintext {
		return errors.New("OCI MySQL requires TLS and a dedicated CA")
	}

	// 信頼する発行者はマウントされた専用 CA に限定する。
	pin, err := hex.DecodeString(fingerprint)
	if err != nil || len(pin) != sha256.Size {
		return errors.New("invalid OCI MySQL certificate fingerprint")
	}
	ca, err := os.ReadFile(path)
	roots := x509.NewCertPool()
	if err != nil || !roots.AppendCertsFromPEM(ca) {
		return errors.New("invalid OCI MySQL CA")
	}

	// SAN のない OCI 証明書は DNS 名の代わりに固定したリーフで識別する。
	// VerifyConnection で毎回 CA チェーン、有効期限、サーバー用途も検証する。
	cfg.TLS = &tls.Config{
		MinVersion:         tls.VersionTLS12,
		InsecureSkipVerify: true, // DNS 名による既定の検証を下記の必須検証で置き換える。
		VerifyConnection: func(state tls.ConnectionState) error {
			if len(state.PeerCertificates) == 0 {
				return errors.New("missing OCI MySQL certificate")
			}
			leaf := state.PeerCertificates[0]
			sum := sha256.Sum256(leaf.Raw)
			if !bytes.Equal(pin, sum[:]) {
				return errors.New("OCI MySQL certificate mismatch")
			}

			intermediates := x509.NewCertPool()
			for _, cert := range state.PeerCertificates[1:] {
				intermediates.AddCert(cert)
			}
			_, err := leaf.Verify(x509.VerifyOptions{
				Roots:         roots,
				Intermediates: intermediates,
				KeyUsages:     []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
			})
			return err
		},
	}
	return nil
}
