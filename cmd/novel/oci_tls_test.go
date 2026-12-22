package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// testPair は DNS SAN を持たない一時的なテスト用 CA とリーフを発行する。
func testPair(t *testing.T, until time.Time, usage x509.ExtKeyUsage) ([]byte, *x509.Certificate) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "Test root"},
		NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageCertSign, IsCA: true, BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}

	// 別の鍵でサーバー証明書を生成し、署名検証も実行する。
	server, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "MySQL_Endpoint_Server"},
		NotBefore: root.NotBefore, NotAfter: until, ExtKeyUsage: []x509.ExtKeyUsage{usage},
	}
	raw, err := x509.CreateCertificate(rand.Reader, template, root, &server.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(raw)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), leaf
}

// TestOCITLS は証明書の識別と発行者・期限・用途の全条件、および降格の拒否を確認する。
func TestOCITLS(t *testing.T) {
	until := time.Now().Add(time.Hour)
	ca, leaf := testPair(t, until, x509.ExtKeyUsageServerAuth)
	other, foreign := testPair(t, until, x509.ExtKeyUsageServerAuth)
	expiredCA, expired := testPair(t, time.Now().Add(-time.Minute), x509.ExtKeyUsageServerAuth)
	clientCA, client := testPair(t, until, x509.ExtKeyUsageClientAuth)
	path := filepath.Join(t.TempDir(), "ca.pem")
	t.Setenv("OCI_MYSQL_CA_FILE", path)
	for _, test := range []struct {
		name      string
		root      []byte
		pin, peer *x509.Certificate
		ok        bool
	}{
		{"valid", ca, leaf, leaf, true},
		{"wrong-pin", ca, foreign, leaf, false},
		{"wrong-root", other, leaf, leaf, false},
		{"expired", expiredCA, expired, expired, false},
		{"client-only", clientCA, client, client, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			if err := os.WriteFile(path, test.root, 0600); err != nil {
				t.Fatal(err)
			}
			t.Setenv("OCI_MYSQL_LEAF_SHA256", fmt.Sprintf("%x", sha256.Sum256(test.pin.Raw)))
			cfg, err := mysql.ParseDSN("tcp(db.invalid:3306)/fixture?tls=true")
			if err != nil || configureOCITLS(cfg) != nil {
				t.Fatal("setup failed")
			}
			if _, err := mysql.NewConnector(cfg); err != nil {
				t.Fatal(err)
			}

			// ドライバーが使用する検証コールバックを直接確認する。
			err = cfg.TLS.VerifyConnection(tls.ConnectionState{PeerCertificates: []*x509.Certificate{test.peer}})
			if (err == nil) != test.ok || cfg.TLS.VerifyConnection(tls.ConnectionState{}) == nil {
				t.Fatal("certificate checks failed")
			}
		})
	}

	// 設定漏れと平文への降格はコネクター作成前に拒否する。
	t.Setenv("OCI_MYSQL_LEAF_SHA256", fmt.Sprintf("%x", sha256.Sum256(leaf.Raw)))
	for _, mode := range []string{"false", "preferred", "skip-verify"} {
		cfg, err := mysql.ParseDSN("tcp(db.invalid:3306)/fixture?tls=" + mode)
		if err != nil || configureOCITLS(cfg) == nil {
			t.Fatal("weak mode was accepted")
		}
	}
	t.Setenv("OCI_MYSQL_LEAF_SHA256", "")
	cfg, err := mysql.ParseDSN("tcp(db.invalid:3306)/fixture?tls=true")
	if err != nil || configureOCITLS(cfg) == nil {
		t.Fatal("empty fingerprint was accepted")
	}
}
