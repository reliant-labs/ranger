package cmd

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

type testCert struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	der  []byte
}

func newCert(t *testing.T, cn string, parent *testCert, isCA bool) *testCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		DNSNames:     []string{"localhost"},
		IPAddresses:  []net.IP{net.IPv4(127, 0, 0, 1)},
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		KeyUsage:     x509.KeyUsageDigitalSignature,
	}
	if isCA {
		tmpl.IsCA, tmpl.BasicConstraintsValid, tmpl.KeyUsage = true, true, x509.KeyUsageCertSign
	}
	signer, signerKey := tmpl, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	c, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCert{cert: c, key: key, der: der}
}

func (c *testCert) write(t *testing.T, dir, name string) (certPath, keyPath string) {
	t.Helper()
	kb, err := x509.MarshalECPrivateKey(c.key)
	if err != nil {
		t.Fatal(err)
	}
	certPath, keyPath = filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certPath, keyPath
}

func TestExtprocTLS(t *testing.T) {
	dir := t.TempDir()
	ca := newCert(t, "ca", nil, true)
	caPath, _ := ca.write(t, dir, "ca")
	srvCert, srvKey := newCert(t, "server", ca, false).write(t, dir, "server")
	client := newCert(t, "envoy", ca, false)
	other := newCert(t, "intruder", newCert(t, "other-ca", nil, true), false)

	if c, err := extprocTLS("", "", ""); c != nil || err != nil {
		t.Fatalf("no certificate: %v, %v; want plaintext", c, err)
	}
	if _, err := extprocTLS("", "", caPath); err == nil {
		t.Fatal("a client CA without a server certificate was accepted")
	}
	cfg, err := extprocTLS(srvCert, srvKey, caPath)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.ClientAuth != tls.RequireAndVerifyClientCert {
		t.Fatalf("ClientAuth = %v, want RequireAndVerifyClientCert", cfg.ClientAuth)
	}

	// A gRPC server with that config: only a client certificate from the CA
	// gets through.
	lis, err := (&net.ListenConfig{}).Listen(context.Background(), "tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	g := grpc.NewServer(grpc.Creds(credentials.NewTLS(cfg)))
	healthpb.RegisterHealthServer(g, health.NewServer())
	go func() { _ = g.Serve(lis) }()
	defer g.Stop()

	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	call := func(c *testCert) error {
		tc := &tls.Config{RootCAs: roots, ServerName: "localhost", MinVersion: tls.VersionTLS12}
		if c != nil {
			tc.Certificates = []tls.Certificate{{Certificate: [][]byte{c.der}, PrivateKey: c.key}}
		}
		conn, err := grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(tc)))
		if err != nil {
			return err
		}
		defer func() { _ = conn.Close() }()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
		return err
	}
	if err := call(client); err != nil {
		t.Fatalf("client certificate from the CA refused: %v", err)
	}
	if err := call(nil); err == nil {
		t.Fatal("a client without a certificate got through")
	}
	if err := call(other); err == nil {
		t.Fatal("a client certificate from another CA got through")
	}
}

func TestExtprocCallerIdentity(t *testing.T) {
	for _, tc := range []struct {
		value, cert, ca string
		ok              bool
	}{
		{"", "", "", true},
		{"none", "c", "", true},
		{"forwarded-client-cert", "", "", true},
		// Review M-a: the header is trusted only from extproc's own sidecar,
		// which never speaks TLS to it.
		{"forwarded-client-cert", "c", "", false},
		{"tls-client-cert", "c", "ca", true},
		{"tls-client-cert", "c", "", false},
		{"bogus", "", "", false},
	} {
		if _, err := extprocCallerIdentity(tc.value, tc.cert, tc.ca); (err == nil) != tc.ok {
			t.Errorf("extprocCallerIdentity(%q, cert %q, ca %q) = %v, want ok %v", tc.value, tc.cert, tc.ca, err, tc.ok)
		}
	}
}
