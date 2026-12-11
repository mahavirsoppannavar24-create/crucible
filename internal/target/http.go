package target

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
	"time"

	"github.com/crucible-verify/crucible/internal/buildinfo"
	"github.com/crucible-verify/crucible/internal/core"
	"github.com/crucible-verify/crucible/internal/errs"
	"github.com/crucible-verify/crucible/internal/model"
	"github.com/crucible-verify/crucible/internal/spec"
)

// ProtocolVersion is the value of crucible.protocol in the HTTP envelope and
// of CRUCIBLE_PROTOCOL for subprocess targets.
const ProtocolVersion = "1"

// maxHTTPResponse bounds a target response. A larger body is a protocol error
// rather than a silently truncated (and therefore unparsable) document.
const maxHTTPResponse = 16 << 20

// httpTarget POSTs one envelope per session to a long-running agent service.
type httpTarget struct {
	trial      *core.TrialEnv
	url        string
	displayURL string // the URL as written in the environment file; never contains resolved secrets
	headers    map[string]string
	timeout    time.Duration
	client     *http.Client
	userAgent  string
}

func newHTTP(ctx context.Context, trial *core.TrialEnv, cfg *spec.HTTPTarget) (core.Target, error) {
	url, err := expandString(ctx, trial, "http.url", cfg.URL)
	if err != nil {
		return nil, err
	}
	headers, err := expandStrings(ctx, trial, "http.headers", cfg.Headers)
	if err != nil {
		return nil, err
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	// Reach the target directly: an HTTP_PROXY in the environment would
	// receive the session input and the configured (possibly secret)
	// headers.
	tr.Proxy = nil
	tr.DialContext = (&net.Dialer{Timeout: 10 * time.Second, KeepAlive: 30 * time.Second}).DialContext
	tr.TLSHandshakeTimeout = 10 * time.Second
	tr.MaxIdleConnsPerHost = 64
	return &httpTarget{
		trial:      trial,
		url:        url,
		displayURL: cfg.URL,
		headers:    headers,
		timeout:    cfg.Timeout.Std(),
		userAgent:  "crucible/" + buildinfo.Get().Version,
		client: &http.Client{
			Transport: tr,
			// A redirect would turn the session POST into something else and
			// would forward the configured headers (possibly credentials) to
			// another host. A 3xx is reported as a failed session instead.
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

type envelope struct {
	Crucible envelopeMeta   `json:"crucible"`
	Input    map[string]any `json:"input"`
}

type envelopeMeta struct {
	Protocol  string            `json:"protocol"`
	Run       string            `json:"run"`
	Scenario  string            `json:"scenario"`
	Trial     int               `json:"trial"`
	Session   envelopeSession   `json:"session"`
	Seed      string            `json:"seed"`
	Now       string            `json:"now"`
	Upstreams map[string]string `json:"upstreams"`
	Deadline  string            `json:"deadline,omitempty"`
}

type envelopeSession struct {
	Key     string `json:"key"`
	Name    string `json:"name"`
	Replica int    `json:"replica"`
}

// httpResult is the success body: every member is optional.
type httpResult struct {
	Output json.RawMessage   `json:"output"`
	Claims []json.RawMessage `json:"claims"`
	Status string            `json:"status"`
}

func (t *httpTarget) scenarioName() string {
	if t.trial.Scenario == nil {
		return ""
	}
	return t.trial.Scenario.Metadata.Name
}

// RunSession implements core.Target.
func (t *httpTarget) RunSession(ctx context.Context, s *core.Session) (*model.SessionOutcome, error) {
	if s.Claims == nil {
		return nil, errs.New(errs.KindInternal, "target.http", "session has no claim sink")
	}
	red := t.trial.Redactor
	out := &model.SessionOutcome{Session: s.Key, Started: time.Now().UTC()}
	defer func() { out.Finished = time.Now().UTC() }()

	env := envelope{
		Crucible: envelopeMeta{
			Protocol:  ProtocolVersion,
			Run:       string(t.trial.Run),
			Scenario:  t.scenarioName(),
			Trial:     t.trial.Index,
			Session:   envelopeSession{Key: s.Key, Name: s.Name, Replica: s.Replica},
			Seed:      s.Seed.String(),
			Now:       s.Now.UTC().Format(time.RFC3339Nano),
			Upstreams: s.Upstreams,
		},
		Input: s.Input,
	}
	if env.Input == nil {
		env.Input = map[string]any{}
	}
	if env.Crucible.Upstreams == nil {
		env.Crucible.Upstreams = map[string]string{}
	}
	deadline := s.Deadline
	if t.timeout > 0 {
		if d := time.Now().Add(t.timeout); deadline.IsZero() || d.Before(deadline) {
			deadline = d
		}
	}
	if !s.Deadline.IsZero() {
		env.Crucible.Deadline = s.Deadline.UTC().Format(time.RFC3339Nano)
	}
	body, err := json.Marshal(env)
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "target.http", err, "session input cannot be encoded as JSON")
	}

	rctx, cancel := ctx, context.CancelFunc(func() {})
	if !deadline.IsZero() {
		rctx, cancel = context.WithDeadline(ctx, deadline)
	}
	defer cancel()

	req, err := http.NewRequestWithContext(rctx, http.MethodPost, t.url, bytes.NewReader(body))
	if err != nil {
		return nil, errs.Wrap(errs.KindInvalidSpec, "target.http", errors.New(errURL(err)), "target.http.url is not a valid URL: "+t.displayURL)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("User-Agent", t.userAgent)
	for k, v := range t.headers {
		if strings.EqualFold(k, "Host") {
			req.Host = v
			continue
		}
		req.Header.Set(k, v)
	}
	if s.TraceParent != "" {
		req.Header.Set("traceparent", s.TraceParent)
	}

	resp, err := t.client.Do(req)
	if err != nil {
		if o := interrupted(rctx, out); o != nil {
			return o, nil
		}
		return nil, t.transportErr(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxHTTPResponse+1))
	if err != nil {
		if o := interrupted(rctx, out); o != nil {
			return o, nil
		}
		return nil, &errs.Error{Kind: errs.KindTarget, Op: "target.http", Subject: t.displayURL, Msg: "reading the response failed", Err: err,
			Hint: "the agent closed the connection mid-response; this is a protocol failure, not an agent verdict"}
	}
	if len(raw) > maxHTTPResponse {
		return nil, errs.Newf(errs.KindTarget, "target.http", "response of %s exceeds the %d MiB limit", t.displayURL, maxHTTPResponse>>20)
	}

	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		out.Status = model.SessionFailed
		out.Error = fmt.Sprintf("target returned HTTP %d", resp.StatusCode)
		finishOutput(red, raw, out)
		return out, nil
	}
	return t.success(ctx, s, raw, out)
}

func (t *httpTarget) success(ctx context.Context, s *core.Session, raw []byte, out *model.SessionOutcome) (*model.SessionOutcome, error) {
	var res httpResult
	if len(bytes.TrimSpace(raw)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(raw))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&res); err != nil {
			return nil, errs.New(errs.KindTarget, "target.http",
				fmt.Sprintf("response of %s is not a Crucible session result (%v); body starts: %s", t.displayURL, err, snippet(t.trial.Redactor, raw, 200, false))).
				WithHint(`a 2xx response must be a JSON object with optional members "output", "claims" and "status"`)
		}
		if _, err := dec.Token(); !errors.Is(err, io.EOF) {
			return nil, errs.New(errs.KindTarget, "target.http", "response of "+t.displayURL+" has trailing data after the JSON object")
		}
	}
	switch res.Status {
	case "", "completed":
		out.Status = model.SessionCompleted
	case "failed":
		out.Status = model.SessionFailed
		out.Error = "the agent reported status failed"
	default:
		return nil, errs.Newf(errs.KindTarget, "target.http", "response of %s has status %q; expected completed or failed", t.displayURL, res.Status)
	}
	pump := newClaimPump(ctx, s.Claims, t.trial.Redactor, s.Key, "http")
	for _, c := range res.Claims {
		pump.feed(c)
	}
	claims, invalid, sinkErr := pump.result()
	if sinkErr != nil {
		return nil, errs.Wrap(errs.KindStore, "target.http", sinkErr, "journaling a claim failed")
	}
	out.Claims = claims
	failOnInvalidClaims(out, invalid)
	finishOutput(t.trial.Redactor, rawOutput(res.Output), out)
	return out, nil
}

// failOnInvalidClaims turns invalid claims into a visible session error. A
// session that would have completed becomes failed, so a malformed claim
// channel shows up in the pass rate instead of vanishing.
func failOnInvalidClaims(out *model.SessionOutcome, invalid string) {
	if invalid == "" {
		return
	}
	if out.Status == model.SessionCompleted {
		out.Status = model.SessionFailed
	}
	if out.Error == "" {
		out.Error = invalid
	} else {
		out.Error += "; " + invalid
	}
}

// interrupted maps an expired or cancelled request context to the matching
// session outcome; it returns nil when the context is still live.
func interrupted(rctx context.Context, out *model.SessionOutcome) *model.SessionOutcome {
	switch {
	case errors.Is(rctx.Err(), context.DeadlineExceeded):
		out.Status = model.SessionTimeout
		out.Error = "session deadline exceeded"
		return out
	case errors.Is(rctx.Err(), context.Canceled):
		out.Status = model.SessionCancelled
		out.Error = "session cancelled"
		return out
	}
	return nil
}

// transportErr classifies a failure to reach the agent. The URL in net/http
// errors is replaced by the unexpanded one so resolved secrets never reach
// error messages.
func (t *httpTarget) transportErr(err error) error {
	hint := "check that the agent service is running and that target.http.url in the environment file is correct"
	var ue interface{ Unwrap() error }
	cause := err
	if errors.As(err, &ue) {
		cause = ue.Unwrap()
	}
	return (&errs.Error{
		Kind: errs.KindTarget, Op: "target.http", Subject: t.displayURL,
		Msg: "cannot reach the agent", Err: cause, Hint: hint,
	})
}

func errURL(err error) string {
	var ue interface{ Unwrap() error }
	if errors.As(err, &ue) && ue.Unwrap() != nil {
		return ue.Unwrap().Error()
	}
	return err.Error()
}

// Close implements core.Target.
func (t *httpTarget) Close(context.Context) error {
	t.client.CloseIdleConnections()
	return nil
}
