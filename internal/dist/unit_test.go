package dist

import (
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/crucible-verify/crucible/internal/errs"
)

func TestCheckBind(t *testing.T) {
	both := Tokens{Client: "c", Worker: "w"}
	cases := []struct {
		addr   string
		tokens Tokens
		ok     bool
	}{
		{"127.0.0.1:18200", Tokens{}, true},
		{"[::1]:18200", Tokens{}, true},
		{"localhost:18200", Tokens{}, true},
		{"127.0.0.5:0", Tokens{}, true},
		{":18200", Tokens{}, false},
		{"0.0.0.0:18200", Tokens{}, false},
		{"10.0.0.4:18200", Tokens{Client: "c"}, false},
		{"10.0.0.4:18200", Tokens{Worker: "w"}, false},
		{"coordinator.internal:18200", Tokens{}, false},
		{"0.0.0.0:18200", both, true},
		{":18200", both, true},
		{"no-port", both, false},
	}
	for _, tc := range cases {
		err := CheckBind(tc.addr, tc.tokens)
		if (err == nil) != tc.ok {
			t.Errorf("CheckBind(%q, %+v) = %v, want ok=%v", tc.addr, tc.tokens, err, tc.ok)
		}
		if err != nil && errs.KindOf(err) != errs.KindConfig {
			t.Errorf("CheckBind(%q) kind = %v, want config", tc.addr, errs.KindOf(err))
		}
	}
}

func TestDecodeJSONIsStrict(t *testing.T) {
	type body struct {
		Worker string `json:"worker"`
		Max    int    `json:"max"`
	}
	cases := []struct {
		name   string
		in     string
		ct     string
		limit  int64
		status int
	}{
		{"valid", `{"worker":"w","max":2}`, "application/json", 1024, 0},
		{"unknown field", `{"worker":"w","max":2,"priority":9}`, "application/json", 1024, 400},
		{"trailing value", `{"worker":"w"} {"max":1}`, "application/json", 1024, 400},
		{"trailing garbage", `{"worker":"w"}x`, "application/json", 1024, 400},
		{"empty", ``, "application/json", 1024, 400},
		{"wrong type", `{"max":"two"}`, "application/json", 1024, 400},
		{"too large", `{"worker":"` + strings.Repeat("w", 2048) + `"}`, "application/json", 1024, 413},
		{"content type", `{"worker":"w"}`, "text/plain", 1024, 415},
		{"no content type", `{"worker":"w","max":2}`, "", 1024, 415},
		{"json prefix is not json", `{"worker":"w","max":2}`, "application/json-seq", 1024, 415},
		{"charset parameter", `{"worker":"w","max":2}`, "application/json; charset=utf-8", 1024, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := httptest.NewRequest(http.MethodPost, "/v1/leases", strings.NewReader(tc.in))
			if tc.ct != "" {
				r.Header.Set("Content-Type", tc.ct)
			}
			w := httptest.NewRecorder()
			var b body
			err := decodeJSON(w, r, tc.limit, &b)
			if tc.status == 0 {
				if err != nil || b.Worker != "w" || b.Max != 2 {
					t.Fatalf("decode = %+v, %v", b, err)
				}
				return
			}
			var he *httpError
			if !errors.As(err, &he) || he.status != tc.status {
				t.Fatalf("err = %v, want status %d", err, tc.status)
			}
		})
	}
}

func TestErrorEnvelopeRoundTrip(t *testing.T) {
	for _, k := range []errs.Kind{errs.KindStaleFence, errs.KindLeaseLost, errs.KindNotFound, errs.KindGuard, errs.KindInvalidSpec, errs.KindConflict, errs.KindUnavailable} {
		w := httptest.NewRecorder()
		r := httptest.NewRequest(http.MethodGet, "/x", nil)
		writeError(w, testLogger(t), r, errs.New(k, "op", "message").WithHint("hint"))
		if w.Code != statusFor(k) {
			t.Errorf("%v: status %d, want %d", k, w.Code, statusFor(k))
		}
		var env ErrorBody
		if err := json.Unmarshal(w.Body.Bytes(), &env); err != nil {
			t.Fatal(err)
		}
		if env.Error.Kind != k.String() || env.Error.Hint != "hint" || !strings.Contains(env.Error.Message, "message") {
			t.Errorf("%v: envelope %+v", k, env)
		}
		err := decodeErrorResponse("GET", "/x", w.Result())
		if errs.KindOf(err) != k || HTTPStatus(err) != statusFor(k) || errs.HintOf(err) != "hint" {
			t.Errorf("%v: client decoded %v (kind %v)", k, err, errs.KindOf(err))
		}
	}
	// Internal errors are reported without their detail.
	w := httptest.NewRecorder()
	writeError(w, testLogger(t), httptest.NewRequest(http.MethodGet, "/x", nil), errs.New(errs.KindStore, "op", "duplicate key violates constraint tasks_pkey"))
	if strings.Contains(w.Body.String(), "tasks_pkey") || w.Code != 500 {
		t.Fatalf("store error leaked detail: %d %s", w.Code, w.Body.String())
	}
}

func TestTokenSet(t *testing.T) {
	req := func(h string) *http.Request {
		r := httptest.NewRequest(http.MethodGet, "/", nil)
		if h != "" {
			r.Header.Set("Authorization", h)
		}
		return r
	}
	ts := tokenSet{"client-secret"}
	for _, h := range []string{"", "Bearer wrong", "Basic client-secret", "Bearer client-secret-x"} {
		if got := ts.authorize(req(h)); got != accessDenied {
			t.Fatalf("token set admitted %q as %v", h, got)
		}
	}
	if ts.authorize(req("Bearer client-secret")) != accessToken || ts.authorize(req("bearer client-secret")) != accessToken {
		t.Fatal("token set refused the right credential")
	}
	either := tokenSet{"c", "w"}
	if either.authorize(req("Bearer w")) != accessToken || either.authorize(req("Bearer c")) != accessToken || either.authorize(req("Bearer x")) != accessDenied {
		t.Fatal("either-token set misbehaves")
	}
	if (tokenSet{""}).authorize(req("")) != accessOpen {
		t.Fatal("an open class must admit unauthenticated requests as open")
	}
	// One open class does not downgrade a request that presents the other
	// class's token: it is authenticated, not merely loopback-admitted.
	if (tokenSet{"", "w"}).authorize(req("Bearer w")) != accessToken || (tokenSet{"", "w"}).authorize(req("Bearer x")) != accessOpen {
		t.Fatal("mixed open/closed set misbehaves")
	}
}

func TestTransient(t *testing.T) {
	if !Transient(errs.New(errs.KindUnavailable, "x", "down")) || !Transient(&errs.Error{Kind: errs.KindInternal, Err: &StatusError{Code: 502}}) {
		t.Fatal("unavailable and 5xx must be transient")
	}
	if Transient(&errs.Error{Kind: errs.KindStaleFence, Err: &StatusError{Code: 409}}) || Transient(errs.New(errs.KindUsage, "x", "bad")) {
		t.Fatal("protocol rejections must not be transient")
	}
}
