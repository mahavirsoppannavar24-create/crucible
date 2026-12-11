package e2e

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/crucible-verify/crucible/internal/testkit"
)

// testCA is a throwaway certificate authority and a server certificate it
// issued for 127.0.0.1 (test code only).
type testCA struct {
	caFile, certFile, keyFile string
	pool                      *x509.CertPool
}

func newTestCA(t *testing.T) testCA {
	t.Helper()
	dir := t.TempDir()
	now := time.Now()
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "crucible e2e test CA"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leafTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "coordinator"},
		NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Hour),
		IPAddresses: []net.IP{net.IPv4(127, 0, 0, 1)},
		KeyUsage:    x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
	}
	leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, &key.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	ca := testCA{
		caFile: filepath.Join(dir, "ca.pem"), certFile: filepath.Join(dir, "tls.crt"), keyFile: filepath.Join(dir, "tls.key"),
		pool: x509.NewCertPool(),
	}
	ca.pool.AddCert(caCert)
	write := func(path, typ string, der []byte) {
		if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: typ, Bytes: der}), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	write(ca.caFile, "CERTIFICATE", caDER)
	write(ca.certFile, "CERTIFICATE", leafDER)
	write(ca.keyFile, "EC PRIVATE KEY", keyDER)
	return ca
}

// awaitCoordinator waits for a started coordinator to print its URL.
func awaitCoordinator(t *testing.T, coord *process) string {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		if m := listening.FindStringSubmatch(coord.out.String()); m != nil {
			return m[1]
		}
		select {
		case <-coord.done:
			t.Fatalf("coordinator exited\n%s", coord.out.String())
		default:
		}
		if time.Now().After(deadline) {
			t.Fatalf("coordinator did not start\n%s", coord.out.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestCoordinatorOverTLS runs a distributed suite with the coordinator
// serving HTTPS and both bearer tokens set: the worker and the submitting
// client verify the coordinator against a private CA, HTTP/2 is negotiated
// by ALPN, plaintext requests to the port are rejected, and a client that
// does not trust the CA refuses to talk (so no token is sent to an
// unverified peer).
func TestCoordinatorOverTLS(t *testing.T) {
	pg := testkit.NewPG(t)
	w := newWorkspace(t)
	ca := newTestCA(t)
	cal := testkit.NewCalendar(t, testkit.CalendarOptions{})
	env := w.writeEnv(envOptions{calendarURL: cal.URL(), command: []string{target("retrier")},
		vars: map[string]string{"AGENT_MODE": "keyed"}})
	w.env = append(w.env, "CRUCIBLE_DATABASE_URL="+pg.DSN,
		"CRUCIBLE_COORDINATOR_TOKEN=e2e-client-token", "CRUCIBLE_WORKER_TOKEN=e2e-worker-token")
	if r := w.crucible(time.Minute, "migrate", "up"); r.code != 0 {
		t.Fatalf("migrate up\n%s", r)
	}

	coord := w.start([]string{"CRUCIBLE_TLS_CERT_FILE=" + ca.certFile, "CRUCIBLE_TLS_KEY_FILE=" + ca.keyFile},
		"coordinator", "--listen", "127.0.0.1:0", "--lease-ttl", "3s")
	url := awaitCoordinator(t, coord)
	if !strings.HasPrefix(url, "https://") {
		t.Fatalf("coordinator URL %q, want https", url)
	}

	hc := &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{RootCAs: ca.pool}, ForceAttemptHTTP2: true,
	}}
	resp, err := hc.Get(url + "/readyz")
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || resp.Proto != "HTTP/2.0" {
		t.Fatalf("readyz over TLS: %d %s, want 200 over HTTP/2.0", resp.StatusCode, resp.Proto)
	}
	if s := status(t, "http://"+strings.TrimPrefix(url, "https://")+"/readyz"); s != http.StatusBadRequest {
		t.Fatalf("plaintext request to the TLS port: %d, want 400", s)
	}

	// Without the CA the client cannot verify the coordinator and stops at
	// the handshake.
	untrusted := w.crucible(time.Minute, "runs", "list", "--coordinator", url)
	if untrusted.code == 0 || !strings.Contains(untrusted.stderr, "certificate") {
		t.Fatalf("runs list without the CA: want a certificate error\n%s", untrusted)
	}

	w.env = append(w.env, "CRUCIBLE_TLS_CA_FILE="+ca.caFile)
	worker := w.start(nil, "worker", "--coordinator", url, "--capacity", "2", "--shutdown-grace", "2s",
		"--policy", w.writeWorkerPolicy(target("retrier")))
	scenario := filepath.Join(repoRoot, "tests", "e2e", "testdata", "distributed", "dist-keyed.yaml")
	run := w.crucible(3*time.Minute, "run", scenario, "--env", env, "--coordinator", url, "--trials", "2", "--label", "tls")
	if run.code != 0 {
		t.Fatalf("distributed run over TLS: want exit 0\n%s\n--- coordinator\n%s\n--- worker\n%s", run, coord.out.String(), worker.out.String())
	}
	list := w.crucible(time.Minute, "runs", "list", "--coordinator", url, "--label", "tls")
	if list.code != 0 || !strings.Contains(list.stdout, "completed") {
		t.Fatalf("runs list over TLS\n%s", list)
	}
}
