// Copyright 2026 TenSafe, Inc.
// Licensed under the Apache License, Version 2.0.

package tidbcdc

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"io"
	"log"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"regexp"
	"sync/atomic"
	"testing"
	"time"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/pingcap/ticdc/pkg/security"
	"github.com/stretchr/testify/require"
)

func TestPDClusterIdentityTLS(t *testing.T) {
	server, credential, redirected := newPDIdentityTLSFixture(t)
	clientTLS, err := credential.ToTLSConfig()
	require.NoError(t, err)
	endpoint, err := url.Parse(server.URL)
	require.NoError(t, err)

	t.Run("matching cluster over mutual TLS", func(t *testing.T) {
		db, mock, err := sqlmock.New()
		require.NoError(t, err)
		defer db.Close()
		mock.ExpectQuery(regexp.QuoteMeta("SELECT INSTANCE FROM INFORMATION_SCHEMA.CLUSTER_INFO WHERE TYPE='pd'")).
			WillReturnRows(sqlmock.NewRows([]string{"INSTANCE"}).
				AddRow(endpoint.Host))
		identity, err := ClusterIdentityWithTLS(t.Context(), db, server.URL, clientTLS)
		require.NoError(t, err)
		require.Equal(t, "tidb:123", identity)
		require.NoError(t, mock.ExpectationsWereMet())
	})

	t.Run("authentication and transport failures precede SQL", func(t *testing.T) {
		untrusted := clientTLS.Clone()
		untrusted.RootCAs = x509.NewCertPool()
		wrongHost := clientTLS.Clone()
		wrongHost.ServerName = "different.invalid"
		withoutClient := clientTLS.Clone()
		withoutClient.GetClientCertificate = nil

		for _, tc := range []struct {
			name, endpoint, message string
			config                  *tls.Config
		}{
			{"untrusted CA", server.URL, "certificate signed by unknown authority", untrusted},
			{"wrong hostname", server.URL, "not different.invalid", wrongHost},
			{"missing client certificate", server.URL, "certificate required", withoutClient},
			{"plain HTTP", "http://" + endpoint.Host, "requires an HTTPS endpoint", clientTLS},
			{"redirect", server.URL + "/redirect", "did not return HTTP 200", clientTLS},
		} {
			t.Run(tc.name, func(t *testing.T) {
				db, mock, err := sqlmock.New()
				require.NoError(t, err)
				defer db.Close()
				_, err = ClusterIdentityWithTLS(t.Context(), db, tc.endpoint, tc.config)
				require.ErrorContains(t, err, tc.message)
				require.NoError(t, mock.ExpectationsWereMet())
			})
		}
		require.False(t, redirected.Load())
	})
}

func newPDIdentityTLSFixture(t *testing.T) (*httptest.Server, *security.Credential, *atomic.Bool) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	require.NoError(t, err)
	certificate := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "TiBridge test client"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		BasicConstraintsValid: true,
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth},
	}
	encoded, err := x509.CreateCertificate(rand.Reader, certificate, certificate, &key.PublicKey, key)
	require.NoError(t, err)
	clientCertificate, err := x509.ParseCertificate(encoded)
	require.NoError(t, err)
	clientCA := x509.NewCertPool()
	clientCA.AddCert(clientCertificate)

	var redirected atomic.Bool
	server := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/pd/api/v1/cluster":
			_, _ = io.WriteString(w, `{"id":123}`)
		case "/pd/api/v1/members":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"members": []map[string][]string{{"client_urls": {"https://" + r.Host}}},
			})
		case "/redirect/pd/api/v1/cluster":
			http.Redirect(w, r, "/must-not-follow", http.StatusFound)
		case "/must-not-follow":
			redirected.Store(true)
			_, _ = io.WriteString(w, `{"id":123}`)
		default:
			http.NotFound(w, r)
		}
	}))
	server.Config.ErrorLog = log.New(io.Discard, "", 0)
	server.EnableHTTP2 = true
	server.TLS = &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
		ClientCAs:  clientCA,
		MinVersion: tls.VersionTLS13,
	}
	server.StartTLS()
	t.Cleanup(server.Close)

	dir := t.TempDir()
	writePEM := func(name, typ string, der []byte) string {
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0600))
		return path
	}
	encodedKey, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)
	credential := &security.Credential{
		CAPath:   writePEM("ca.pem", "CERTIFICATE", server.Certificate().Raw),
		CertPath: writePEM("client.pem", "CERTIFICATE", encoded),
		KeyPath:  writePEM("client.key", "PRIVATE KEY", encodedKey),
	}
	return server, credential, &redirected
}
