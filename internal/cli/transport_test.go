package cli

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
)

// writeSelfSigned writes a self-signed certificate for 127.0.0.1 valid in
// [notBefore, notAfter] and its key, and returns their paths.
func writeSelfSigned(t *testing.T, dir string, notBefore, notAfter time.Time) (string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "coordinator.test"},
		NotBefore:    notBefore, NotAfter: notAfter,
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:    x509.KeyUsageDigitalSignature,
		ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kder, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile := filepath.Join(dir, "tls.crt"), filepath.Join(dir, "tls.key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kder}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

func TestCheckServeTransport(t *testing.T) {
	for _, tc := range []struct {
		addr          string
		tls, insecure bool
		ok            bool
	}{
		{"127.0.0.1:18200", false, false, true},
		{"[::1]:18200", false, false, true},
		{"localhost:18200", false, false, true},
		{"0.0.0.0:18200", false, false, false},
		{":18200", false, false, false},
		{"10.1.2.3:18200", false, false, false},
		{"coordinator:18200", false, false, false},
		{"0.0.0.0:18200", true, false, true},
		{"0.0.0.0:18200", false, true, true},
	} {
		err := checkServeTransport(tc.addr, tc.tls, tc.insecure)
		if (err == nil) != tc.ok {
			t.Errorf("checkServeTransport(%q, tls=%v, insecure=%v) = %v, want ok=%v", tc.addr, tc.tls, tc.insecure, err, tc.ok)
		}
		if err != nil && !errs.Is(err, errs.KindConfig) {
			t.Errorf("%q: error kind %v, want config", tc.addr, err)
		}
	}
}

func TestCheckClientTransport(t *testing.T) {
	for _, tc := range []struct {
		url, token string
		insecure   bool
		ok         bool
	}{
		{"http://127.0.0.1:18200", "s3cr3t-v4lue", false, true},
		{"http://localhost:18200/", "s3cr3t-v4lue", false, true},
		{"http://[::1]:18200", "s3cr3t-v4lue", false, true},
		{"https://coordinator.example:18200", "s3cr3t-v4lue", false, true},
		{"http://coordinator:18200", "", false, true}, // nothing secret to send
		{"http://coordinator:18200", "s3cr3t-v4lue", false, false},
		{"http://10.0.0.5:18200", "s3cr3t-v4lue", false, false},
		{"http://127.0.0.1.attacker.example:18200", "s3cr3t-v4lue", false, false},
		{"http://coordinator:18200", "s3cr3t-v4lue", true, true},
	} {
		err := checkClientTransport(tc.url, tc.token, tc.insecure)
		if (err == nil) != tc.ok {
			t.Errorf("checkClientTransport(%q, token=%v, insecure=%v) = %v, want ok=%v", tc.url, tc.token != "", tc.insecure, err, tc.ok)
		}
		if err != nil && strings.Contains(err.Error(), tc.token) {
			t.Errorf("error quotes the token: %v", err)
		}
	}
}

func TestServerTLS(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()
	cert, key := writeSelfSigned(t, dir, now.Add(-time.Hour), now.Add(time.Hour))

	if c, err := serverTLS("", "", now); c != nil || err != nil {
		t.Fatalf("no files: %v %v, want plaintext", c, err)
	}
	c, err := serverTLS(cert, key, now)
	if err != nil || c == nil || len(c.Certificates) != 1 {
		t.Fatalf("valid pair: %v %v", c, err)
	}
	for name, files := range map[string][2]string{
		"cert only":   {cert, ""},
		"key only":    {"", key},
		"swapped":     {key, cert},
		"missing key": {cert, filepath.Join(dir, "absent.key")},
	} {
		if _, err := serverTLS(files[0], files[1], now); !errs.Is(err, errs.KindConfig) {
			t.Errorf("%s: %v, want a config error", name, err)
		}
	}
	// A different key does not match the certificate.
	other := t.TempDir()
	_, otherKey := writeSelfSigned(t, other, now.Add(-time.Hour), now.Add(time.Hour))
	if _, err := serverTLS(cert, otherKey, now); !errs.Is(err, errs.KindConfig) {
		t.Errorf("mismatched key: %v, want a config error", err)
	}
	// An expired certificate is refused at start rather than by every client.
	expDir := t.TempDir()
	expCert, expKey := writeSelfSigned(t, expDir, now.Add(-2*time.Hour), now.Add(-time.Hour))
	if _, err := serverTLS(expCert, expKey, now); !errs.Is(err, errs.KindConfig) || !strings.Contains(err.Error(), "expired") {
		t.Errorf("expired certificate: %v", err)
	}
}

// TestCoordinatorRefusesPlaintextOffLoopback: with both tokens set, a
// non-loopback bind still needs TLS or the explicit acknowledgement, and the
// refusal comes before the database is contacted.
func TestCoordinatorRefusesPlaintextOffLoopback(t *testing.T) {
	env := map[string]string{
		"CRUCIBLE_DATABASE_URL":      "postgres://u:pw-not-shown@127.0.0.1:1/x",
		"CRUCIBLE_COORDINATOR_TOKEN": "client-token-value",
		"CRUCIBLE_WORKER_TOKEN":      "worker-token-value",
	}
	code, _, stderr := invoke(t, t.TempDir(), env, "coordinator", "--listen", "0.0.0.0:18299")
	if code != errs.ExitUsage || !strings.Contains(stderr, "plaintext") || !strings.Contains(stderr, "--tls-cert") {
		t.Fatalf("exit %d: %s", code, stderr)
	}
	if strings.Contains(stderr, "pw-not-shown") || strings.Contains(stderr, "token-value") {
		t.Fatalf("credential leaked: %s", stderr)
	}

	// Half a key pair is a configuration error, also before the database.
	code, _, stderr = invoke(t, t.TempDir(), env, "coordinator", "--listen", "0.0.0.0:18299", "--tls-cert", "/nonexistent/tls.crt")
	if code != errs.ExitUsage || !strings.Contains(stderr, "together") {
		t.Fatalf("cert without key: exit %d: %s", code, stderr)
	}

	// A malformed acknowledgement does not default to either value.
	bad := map[string]string{EnvInsecureH2C: "yes please"}
	for k, v := range env {
		bad[k] = v
	}
	code, _, stderr = invoke(t, t.TempDir(), bad, "coordinator", "--listen", "0.0.0.0:18299")
	if code != errs.ExitUsage || !strings.Contains(stderr, EnvInsecureH2C) {
		t.Fatalf("malformed %s: exit %d: %s", EnvInsecureH2C, code, stderr)
	}

	// With the acknowledgement (or TLS) the transport check passes and the
	// next failure is the unreachable database.
	ack := map[string]string{EnvInsecureH2C: "true"}
	for k, v := range env {
		ack[k] = v
	}
	code, _, stderr = invoke(t, t.TempDir(), ack, "coordinator", "--listen", "0.0.0.0:18299")
	if code != errs.ExitInfrastructure || !strings.Contains(stderr, "cannot reach the database") {
		t.Fatalf("acknowledged plaintext: exit %d: %s", code, stderr)
	}
	now := time.Now()
	cert, key := writeSelfSigned(t, t.TempDir(), now.Add(-time.Hour), now.Add(time.Hour))
	code, _, stderr = invoke(t, t.TempDir(), env, "coordinator", "--listen", "0.0.0.0:18299", "--tls-cert", cert, "--tls-key", key)
	if code != errs.ExitInfrastructure || !strings.Contains(stderr, "cannot reach the database") {
		t.Fatalf("TLS: exit %d: %s", code, stderr)
	}
}

// TestClientsRefuseTokenOverPlaintext: neither the run client nor the
// worker sends its token over http:// to a non-loopback host. Both fail
// with a configuration error before connecting (192.0.2.0/24 is reserved
// for documentation and never answers).
func TestClientsRefuseTokenOverPlaintext(t *testing.T) {
	env := map[string]string{
		"CRUCIBLE_COORDINATOR_TOKEN": "client-token-value",
		"CRUCIBLE_WORKER_TOKEN":      "worker-token-value",
	}
	code, _, stderr := invoke(t, t.TempDir(), env, "runs", "list", "--coordinator", "http://192.0.2.1:18200")
	if code != errs.ExitUsage || !strings.Contains(stderr, "refusing to send the coordinator token") {
		t.Fatalf("runs list: exit %d: %s", code, stderr)
	}
	code, _, stderr = invoke(t, t.TempDir(), env, "worker", "--coordinator", "http://coordinator:18200", "--unrestricted")
	if code != errs.ExitUsage || !strings.Contains(stderr, "refusing to send the coordinator token") {
		t.Fatalf("worker: exit %d: %s", code, stderr)
	}
	if strings.Contains(stderr, "token-value") {
		t.Fatalf("token leaked: %s", stderr)
	}
	// An unreadable CA bundle is reported, not ignored.
	env[EnvTLSCAFile] = filepath.Join(t.TempDir(), "absent.pem")
	code, _, stderr = invoke(t, t.TempDir(), env, "runs", "list", "--coordinator", "https://192.0.2.1:18200")
	if code != errs.ExitUsage || !strings.Contains(stderr, EnvTLSCAFile) {
		t.Fatalf("missing CA file: exit %d: %s", code, stderr)
	}
}

type recordingSink struct {
	recs []model.AuditRecord
	err  error
}

func (r *recordingSink) Audit(_ context.Context, rec model.AuditRecord) error {
	if r.err != nil {
		return r.err
	}
	r.recs = append(r.recs, rec)
	return nil
}

func TestAuditPlaintextBind(t *testing.T) {
	sink := &recordingSink{}
	if err := auditPlaintextBind(context.Background(), sink, "0.0.0.0:18200"); err != nil {
		t.Fatal(err)
	}
	if len(sink.recs) != 1 {
		t.Fatalf("%d records", len(sink.recs))
	}
	r := sink.recs[0]
	if r.Action != "coordinator.bind" || r.Decision != model.AuditAllow || r.Subject != "0.0.0.0:18200" || !strings.Contains(r.Reason, "--insecure-h2c") {
		t.Fatalf("record %+v", r)
	}
	// Unrecorded, the acknowledgement does not count.
	sink = &recordingSink{err: errors.New("database gone")}
	if err := auditPlaintextBind(context.Background(), sink, "0.0.0.0:18200"); !errs.Is(err, errs.KindUnavailable) {
		t.Fatalf("audit failure: %v", err)
	}
}

// TestWorkerRequiresPolicyDecision: a worker never starts without either a
// policy file or an explicit --unrestricted, and not with both; a malformed
// policy file is a configuration error.
func TestWorkerRequiresPolicyDecision(t *testing.T) {
	env := map[string]string{"CRUCIBLE_WORKER_TOKEN": "worker-token-value"}
	code, _, stderr := invoke(t, t.TempDir(), env, "worker", "--coordinator", "http://127.0.0.1:9")
	if code != errs.ExitUsage || !strings.Contains(stderr, "no worker policy") || !strings.Contains(stderr, EnvWorkerPolicyFile) {
		t.Fatalf("no policy: exit %d: %s", code, stderr)
	}
	dir := t.TempDir()
	policy := filepath.Join(dir, "policy.yaml")
	if err := os.WriteFile(policy, []byte("commandz: []\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	code, _, stderr = invoke(t, dir, env, "worker", "--coordinator", "http://127.0.0.1:9", "--policy", policy)
	if code != errs.ExitUsage || !strings.Contains(stderr, "commandz") {
		t.Fatalf("malformed policy: exit %d: %s", code, stderr)
	}
	env[EnvWorkerUnrestricted] = "true"
	code, _, stderr = invoke(t, dir, env, "worker", "--coordinator", "http://127.0.0.1:9", "--policy", policy)
	if code != errs.ExitUsage || !strings.Contains(stderr, "exclusive") {
		t.Fatalf("policy and unrestricted: exit %d: %s", code, stderr)
	}
}
