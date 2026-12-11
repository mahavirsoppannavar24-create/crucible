package cli

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"net"
	"net/netip"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/dist"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
)

// Transport security settings. Bearer tokens are the coordinator's only
// authentication, so the channel that carries them decides who can submit
// runs (and thereby make every worker execute a submitted command): a token
// sent in clear across a network is a token given to that network.
const (
	// EnvTLSCertFile and EnvTLSKeyFile name the coordinator's PEM
	// certificate chain and private key.
	EnvTLSCertFile = "CRUCIBLE_TLS_CERT_FILE"
	EnvTLSKeyFile  = "CRUCIBLE_TLS_KEY_FILE"
	// EnvTLSCAFile names PEM CA certificates that clients and workers trust
	// for an https coordinator, in addition to the system roots.
	EnvTLSCAFile = "CRUCIBLE_TLS_CA_FILE"
	// EnvInsecureH2C acknowledges that the network between the coordinator
	// and its clients is trusted (or encrypted below HTTP, e.g. by a service
	// mesh), allowing plaintext h2c with bearer tokens off loopback.
	EnvInsecureH2C = "CRUCIBLE_INSECURE_H2C"
	// EnvWorkerPolicyFile names the worker policy file (runner.WorkerPolicy)
	// that bounds what tasks may run, inherit and resolve on a worker.
	EnvWorkerPolicyFile = "CRUCIBLE_WORKER_POLICY_FILE"
	// EnvWorkerUnrestricted acknowledges that the worker runs whatever the
	// holders of the client token submit.
	EnvWorkerUnrestricted = "CRUCIBLE_WORKER_UNRESTRICTED"
)

// isLoopbackHost reports whether host is a literal loopback IP or
// "localhost". Other names do not count: what they resolve to can change
// after the check.
func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if err != nil {
		return false
	}
	return ip.Unmap().IsLoopback()
}

// loopbackAddr reports whether a host:port listen address is loopback.
func loopbackAddr(addr string) bool {
	host, _, err := net.SplitHostPort(addr)
	return err == nil && isLoopbackHost(host)
}

// insecureH2C resolves the plaintext acknowledgement from the flag or
// CRUCIBLE_INSECURE_H2C. A value that is not a boolean is an error rather
// than "false", so a typo cannot silently change the transport policy.
func (a *app) insecureH2C(flag bool) (bool, error) {
	return a.boolSetting(flag, EnvInsecureH2C)
}

// boolSetting resolves a boolean flag that has an environment variable
// fallback; a value that is not a boolean is an error.
func (a *app) boolSetting(flag bool, env string) (bool, error) {
	if flag {
		return true, nil
	}
	v := strings.TrimSpace(a.io.Getenv(env))
	if v == "" {
		return false, nil
	}
	b, err := strconv.ParseBool(v)
	if err != nil {
		return false, errs.Newf(errs.KindConfig, "cli", "%s=%q is not a boolean", env, v).
			WithHint("use true or false")
	}
	return b, nil
}

// checkServeTransport refuses to serve plaintext on a non-loopback address
// unless the operator acknowledged a trusted network. dist.CheckBind has
// already required tokens for such an address; this check is about the
// tokens' confidentiality, which TLS provides and h2c does not.
func checkServeTransport(addr string, tlsOn, insecure bool) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return &errs.Error{Kind: errs.KindConfig, Op: "coordinator.bind", Msg: "invalid listen address " + addr,
			Hint: "use host:port, e.g. 127.0.0.1:18200", Err: err}
	}
	if tlsOn || insecure || isLoopbackHost(host) {
		return nil
	}
	return errs.Newf(errs.KindConfig, "coordinator.bind",
		"refusing to serve plaintext HTTP on non-loopback address %s: bearer tokens would cross the network unencrypted", addr).
		WithHint("pass --tls-cert and --tls-key (or set " + EnvTLSCertFile + " and " + EnvTLSKeyFile + "), bind 127.0.0.1, " +
			"or pass --insecure-h2c (" + EnvInsecureH2C + "=true) if the network path is trusted or encrypted below HTTP")
}

// serverTLS loads the coordinator's certificate. Both files or neither must
// be given; nil means plaintext. The certificate is read once: after
// rotating it, restart the coordinator (its state is in PostgreSQL, and
// clients and workers retry).
func serverTLS(certFile, keyFile string, now time.Time) (*tls.Config, error) {
	if certFile == "" && keyFile == "" {
		return nil, nil
	}
	if certFile == "" || keyFile == "" {
		return nil, errs.Newf(errs.KindConfig, "cli", "a TLS certificate and its key must be given together").
			WithHint("pass both --tls-cert and --tls-key (or " + EnvTLSCertFile + " and " + EnvTLSKeyFile + ")")
	}
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		// The key file's content never appears in these errors; the paths do.
		return nil, (&errs.Error{Kind: errs.KindConfig, Op: "cli", Msg: fmt.Sprintf("cannot load the TLS key pair %s, %s", certFile, keyFile), Err: err}).
			WithHint("both files must be PEM; the certificate file may hold the chain, leaf first")
	}
	leaf := cert.Leaf
	if leaf == nil && len(cert.Certificate) > 0 {
		if leaf, err = x509.ParseCertificate(cert.Certificate[0]); err != nil {
			return nil, errs.Wrap(errs.KindConfig, "cli", err, "parse TLS certificate "+certFile)
		}
	}
	if leaf != nil && now.After(leaf.NotAfter) {
		return nil, errs.Newf(errs.KindConfig, "cli", "TLS certificate %s expired at %s", certFile, leaf.NotAfter.UTC().Format(time.RFC3339)).
			WithHint("renew the certificate; every client would refuse it")
	}
	return &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12}, nil
}

// clientTLS returns the TLS configuration for https coordinators: the
// system roots plus CRUCIBLE_TLS_CA_FILE when it is set, nil otherwise
// (system roots only).
func (a *app) clientTLS() (*tls.Config, error) {
	caFile := strings.TrimSpace(a.io.Getenv(EnvTLSCAFile))
	if caFile == "" {
		return nil, nil
	}
	pem, err := os.ReadFile(caFile)
	if err != nil {
		return nil, errs.Wrap(errs.KindConfig, "cli", err, EnvTLSCAFile+": cannot read "+caFile)
	}
	pool, err := x509.SystemCertPool()
	if err != nil || pool == nil {
		pool = x509.NewCertPool()
	}
	if !pool.AppendCertsFromPEM(pem) {
		return nil, errs.Newf(errs.KindConfig, "cli", "%s: %s holds no PEM certificate", EnvTLSCAFile, caFile)
	}
	return &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12}, nil
}

// checkClientTransport refuses to send a bearer token over plaintext HTTP to
// a host that is not loopback, unless the trusted-network acknowledgement is
// set. Without a token nothing secret is sent, and the coordinator admits
// tokenless calls from loopback peers only. A URL that does not parse is
// left to the client, which reports it on every call.
func checkClientTransport(rawURL, token string, insecure bool) error {
	if token == "" || insecure {
		return nil
	}
	u, err := url.Parse(strings.TrimRight(rawURL, "/"))
	if err != nil || u.Scheme != "http" || isLoopbackHost(u.Hostname()) {
		return nil
	}
	return errs.Newf(errs.KindConfig, "cli",
		"refusing to send the coordinator token over plaintext HTTP to %s", u.Host).
		WithHint("use an https:// coordinator URL (set " + EnvTLSCAFile + " for a private CA), " +
			"or set " + EnvInsecureH2C + "=true if the network path is trusted or encrypted below HTTP")
}

// coordinatorClient returns a client for the coordinator at url that
// authenticates with token, after checking that the token would not travel
// in clear.
func (a *app) coordinatorClient(url, token, userAgent string) (*dist.Client, error) {
	insecure, err := a.insecureH2C(false)
	if err != nil {
		return nil, err
	}
	if err := checkClientTransport(url, token, insecure); err != nil {
		return nil, err
	}
	opts := []dist.ClientOption{dist.WithUserAgent(userAgent)}
	tc, err := a.clientTLS()
	if err != nil {
		return nil, err
	}
	if tc != nil {
		opts = append(opts, dist.WithTLSConfig(tc))
	}
	return dist.NewClient(url, token, opts...), nil
}

// client returns a coordinator client for run endpoints (the client token).
func (a *app) client(url string) (*dist.Client, error) {
	return a.coordinatorClient(url, a.settings.CoordinatorToken, "crucible/"+buildinfo.Get().Version)
}

// envTLSFiles returns flag values, falling back to the environment.
func (a *app) envTLSFiles(certFlag, keyFlag string) (string, string) {
	cert, key := certFlag, keyFlag
	if cert == "" {
		cert = strings.TrimSpace(a.io.Getenv(EnvTLSCertFile))
	}
	if key == "" {
		key = strings.TrimSpace(a.io.Getenv(EnvTLSKeyFile))
	}
	return cert, key
}

// auditPlaintextBind records the operator's acknowledgement that the
// coordinator serves plaintext off loopback. An acknowledgement that cannot
// be recorded is not accepted: the coordinator does not start.
func auditPlaintextBind(ctx context.Context, sink core.AuditSink, addr string) error {
	rec := model.AuditRecord{
		Actor: "coordinator", Action: "coordinator.bind", Decision: model.AuditAllow, Subject: addr,
		Reason: "plaintext h2c on a non-loopback address acknowledged with --insecure-h2c (" + EnvInsecureH2C + ")",
		Detail: map[string]any{"tls": false, "insecureH2C": true, "version": buildinfo.Get().Version},
	}
	if err := sink.Audit(ctx, rec); err != nil {
		return errs.Wrap(errs.KindUnavailable, "cli.coordinator", err, "record the --insecure-h2c acknowledgement in the audit log")
	}
	return nil
}
