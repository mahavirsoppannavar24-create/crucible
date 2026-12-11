package dist

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net"
	"net/http"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
)

// statusFor maps an error kind to its HTTP status. The mapping is part of
// the protocol: clients turn the envelope kind back into an errs.Kind, and
// fall back to the status only when the body is not an envelope (a proxy
// in between answered).
func statusFor(k errs.Kind) int {
	switch k {
	case errs.KindInvalidSpec, errs.KindUsage, errs.KindConfig:
		return http.StatusBadRequest
	case errs.KindGuard:
		return http.StatusForbidden
	case errs.KindNotFound:
		return http.StatusNotFound
	case errs.KindConflict, errs.KindStaleFence, errs.KindLeaseLost, errs.KindDivergence:
		return http.StatusConflict
	case errs.KindUnavailable, errs.KindCancelled:
		return http.StatusServiceUnavailable
	case errs.KindTimeout:
		return http.StatusGatewayTimeout
	default:
		return http.StatusInternalServerError
	}
}

// kindByName inverts errs.Kind.String.
var kindByName = func() map[string]errs.Kind {
	m := map[string]errs.Kind{}
	for k := errs.Kind(0); k < 64; k++ {
		name := k.String()
		if strings.HasPrefix(name, "kind(") {
			break
		}
		m[name] = k
	}
	return m
}()

func kindForStatus(status int) errs.Kind {
	switch {
	case status == http.StatusUnauthorized || status == http.StatusForbidden:
		return errs.KindConfig
	case status == http.StatusNotFound:
		return errs.KindNotFound
	case status == http.StatusConflict:
		return errs.KindConflict
	case status == http.StatusRequestEntityTooLarge || status == http.StatusBadRequest:
		return errs.KindUsage
	case status == http.StatusGatewayTimeout:
		return errs.KindTimeout
	case status == http.StatusTooManyRequests || status >= 500:
		return errs.KindUnavailable
	default:
		return errs.KindInternal
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// writeError renders err as the error envelope. Internal and store errors
// are logged in full and reported generically: their messages can carry
// SQL and driver detail that clients have no use for.
func writeError(w http.ResponseWriter, log *slog.Logger, r *http.Request, err error) {
	var he *httpError
	if errors.As(err, &he) {
		writeJSON(w, he.status, ErrorBody{Error: ErrorDetail{Kind: he.kind.String(), Message: he.msg, Hint: he.hint}})
		return
	}
	kind := errs.KindOf(err)
	status := statusFor(kind)
	msg := err.Error()
	if kind == errs.KindInternal || kind == errs.KindStore {
		log.Error("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
		msg = "the coordinator failed to process the request; see its log"
	} else if status >= 500 {
		log.Warn("request failed", "method", r.Method, "path", r.URL.Path, "error", err)
	}
	writeJSON(w, status, ErrorBody{Error: ErrorDetail{Kind: kind.String(), Message: msg, Hint: errs.HintOf(err)}})
}

// httpError carries an explicit status for protocol-level failures
// (authentication, body size, method) that have no natural errs kind.
type httpError struct {
	status int
	kind   errs.Kind
	msg    string
	hint   string
}

func (e *httpError) Error() string { return e.msg }

// decodeJSON decodes exactly one JSON value from the request body into v,
// refusing a content type other than application/json (including none),
// unknown fields, trailing data and bodies above limit.
func decodeJSON(w http.ResponseWriter, r *http.Request, limit int64, v any) error {
	if err := requireJSON(r); err != nil {
		return err
	}
	body := http.MaxBytesReader(w, r.Body, limit)
	dec := json.NewDecoder(body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return decodeError(err, limit)
	}
	var extra json.RawMessage
	if err := dec.Decode(&extra); !errors.Is(err, io.EOF) {
		if err != nil {
			if de := decodeError(err, limit); isTooLarge(de) {
				return de
			}
		}
		return &httpError{status: http.StatusBadRequest, kind: errs.KindUsage, msg: "request body contains data after the JSON value"}
	}
	return nil
}

func decodeError(err error, limit int64) error {
	var mbe *http.MaxBytesError
	if errors.As(err, &mbe) {
		return &httpError{status: http.StatusRequestEntityTooLarge, kind: errs.KindUsage,
			msg: fmt.Sprintf("request body exceeds %d bytes", limit)}
	}
	if errors.Is(err, io.EOF) {
		return &httpError{status: http.StatusBadRequest, kind: errs.KindUsage, msg: "request body is empty"}
	}
	return &httpError{status: http.StatusBadRequest, kind: errs.KindUsage, msg: "invalid request body: " + err.Error()}
}

func isTooLarge(err error) bool {
	var he *httpError
	return errors.As(err, &he) && he.status == http.StatusRequestEntityTooLarge
}

// requireJSON refuses a request whose declared media type is not
// application/json. A missing Content-Type is refused too, even for POSTs
// without a body: a browser sends a cross-origin POST without a preflight
// only when its content type is absent or one of the CORS-safelisted types
// (text/plain, form encodings), so demanding application/json forces every
// browser-originated POST through a preflight, which this API never grants.
func requireJSON(r *http.Request) error {
	ct := r.Header.Get("Content-Type")
	if mt, _, err := mime.ParseMediaType(ct); err == nil && mt == "application/json" {
		return nil
	}
	msg := "a Content-Type of application/json is required"
	if ct != "" {
		msg = fmt.Sprintf("content type %q is not supported; %s", ct, msg)
	}
	return &httpError{status: http.StatusUnsupportedMediaType, kind: errs.KindUsage, msg: msg,
		hint: "send Content-Type: application/json (also on POSTs without a body)"}
}

// refuseBrowser rejects requests that a web browser made on behalf of a
// page. The API has no browser clients and sets no CORS headers, so a
// browser can never read its responses; what remains is a page making a
// browser send state-changing requests to it (cross-site request forgery
// against a coordinator on the developer's own machine). Browsers mark such
// requests: Origin on every cross-origin request and on every POST, and
// Sec-Fetch-Site (with a value other than "none", which is reserved for
// navigations the user started) on requests to trustworthy origins, which
// include http://127.0.0.1. The crucible client and workers send neither.
func refuseBrowser(r *http.Request) error {
	if o := r.Header.Get("Origin"); o != "" {
		return &httpError{status: http.StatusForbidden, kind: errs.KindUsage,
			msg:  fmt.Sprintf("requests from web pages are refused (Origin %q)", o),
			hint: "the coordinator API serves crucible clients and workers only"}
	}
	if s := r.Header.Get("Sec-Fetch-Site"); s != "" && s != "none" {
		return &httpError{status: http.StatusForbidden, kind: errs.KindUsage,
			msg:  fmt.Sprintf("requests from web pages are refused (Sec-Fetch-Site %q)", s),
			hint: "the coordinator API serves crucible clients and workers only"}
	}
	return nil
}

// requireLoopback admits an unauthenticated request to an open endpoint
// class only when it arrived from a loopback peer and is addressed to a
// loopback host. The peer check keeps the class closed if the handler is
// ever served on a non-loopback listener. The Host check defeats DNS
// rebinding: a page on attacker.example whose name is re-pointed at
// 127.0.0.1 reaches the listener from a loopback peer, but its browser
// still sends Host: attacker.example, and only loopback literals and
// "localhost" (which a page cannot re-point) are accepted. The port is not
// compared: a browser derives Host from the URL it connected to, so the
// host name alone decides whether the page could have chosen it.
func requireLoopback(r *http.Request) error {
	peer, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		peer = r.RemoteAddr
	}
	if !isLoopback(peer) {
		return &httpError{status: http.StatusForbidden, kind: errs.KindConfig,
			msg:  "endpoints without a token accept only loopback peers",
			hint: "set CRUCIBLE_COORDINATOR_TOKEN and CRUCIBLE_WORKER_TOKEN to serve other hosts"}
	}
	host, _, err := net.SplitHostPort(r.Host)
	if err != nil {
		host = r.Host
	}
	if !isLoopback(host) {
		return &httpError{status: http.StatusForbidden, kind: errs.KindConfig,
			msg:  fmt.Sprintf("endpoints without a token accept only requests addressed to 127.0.0.1, [::1] or localhost (Host %q)", r.Host),
			hint: "address the coordinator by a loopback address, or set CRUCIBLE_COORDINATOR_TOKEN and CRUCIBLE_WORKER_TOKEN"}
	}
	return nil
}

// access is the outcome of checking a request against a tokenSet.
type access int

const (
	accessDenied access = iota
	// accessToken: the request presented a configured token.
	accessToken
	// accessOpen: the request presented no matching token, but one of the
	// classes has no token. Callers must still apply requireLoopback.
	accessOpen
)

// tokenSet authorizes requests against the tokens of one or more classes.
// A class with an empty token is open, to loopback callers only: CheckBind
// refuses to listen beyond loopback with an open class, and the endpoint
// wrapper applies requireLoopback to every request admitted as open.
type tokenSet []string

func (ts tokenSet) authorize(r *http.Request) access {
	got, ok := bearer(r)
	open := false
	for _, want := range ts {
		if want == "" {
			open = true
			continue
		}
		if ok && tokenEqual(got, want) {
			return accessToken
		}
	}
	if open {
		return accessOpen
	}
	return accessDenied
}

// tokenEqual compares in constant time. Hashing first makes the comparison
// independent of the lengths too (subtle.ConstantTimeCompare returns early
// on a length mismatch).
func tokenEqual(got, want string) bool {
	a := sha256.Sum256([]byte(got))
	b := sha256.Sum256([]byte(want))
	return subtle.ConstantTimeCompare(a[:], b[:]) == 1
}

func bearer(r *http.Request) (string, bool) {
	h := r.Header.Get(headerAuth)
	scheme, tok, ok := strings.Cut(h, " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || tok == "" {
		return "", false
	}
	return strings.TrimSpace(tok), true
}
