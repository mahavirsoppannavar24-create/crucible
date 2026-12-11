package plugin

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestHelperProcess is not a test: it is the plugin process that the host
// tests start by re-executing the test binary (the pattern used by os/exec's
// own tests). It speaks the plugin protocol on stdin and stdout and is
// steered by environment variables and by the config member of each request.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("CRUCIBLE_HELPER") != "plugin" {
		return
	}
	runHelperPlugin()
	os.Exit(0)
}

type helperMsg struct {
	ID     *json.RawMessage `json:"id"`
	Method string           `json:"method"`
	Params json.RawMessage  `json:"params"`
}

func runHelperPlugin() {
	var wmu sync.Mutex
	write := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	logf := func(format string, args ...any) {
		p := os.Getenv("HELPER_LOG")
		if p == "" {
			return
		}
		f, err := os.OpenFile(p, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
		if err != nil {
			return
		}
		defer f.Close()
		fmt.Fprintf(f, format+"\n", args...)
	}
	logf("start pid=%d", os.Getpid())

	proto := os.Getenv("HELPER_PROTOCOL")
	if proto == "" {
		proto = "1"
	}
	caps := []string{"target", "probe", "step", "extractor"}
	if c, ok := os.LookupEnv("HELPER_CAPS"); ok {
		caps = nil
		for _, s := range strings.Split(c, ",") {
			if s != "" {
				caps = append(caps, s)
			}
		}
	}

	var cmu sync.Mutex
	cancels := map[string]chan struct{}{}
	var cancelled []string

	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 64<<20)
	for sc.Scan() {
		var m helperMsg
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			continue
		}
		id := ""
		if m.ID != nil {
			id = string(*m.ID)
		}
		switch m.Method {
		case "initialize":
			if os.Getenv("HELPER_NOINIT") != "" {
				time.Sleep(time.Hour)
			}
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"protocol": proto, "capabilities": caps}})
		case "shutdown":
			logf("shutdown")
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{}})
		case "":
			// A response to a request the plugin sent (id 99 below).
			logf("reply %s", sc.Text())
		case "exit":
			logf("exit")
			if os.Getenv("HELPER_IGNORE_EXIT") != "" {
				continue
			}
			os.Exit(0)
		case "$/cancelRequest":
			var p struct {
				ID json.RawMessage `json:"id"`
			}
			_ = json.Unmarshal(m.Params, &p)
			cmu.Lock()
			cancelled = append(cancelled, string(p.ID))
			if ch, ok := cancels[string(p.ID)]; ok {
				close(ch)
				delete(cancels, string(p.ID))
			}
			cmu.Unlock()
		default:
			ch := make(chan struct{})
			cmu.Lock()
			cancels[id] = ch
			cmu.Unlock()
			go helperRequest(m, ch, write, func() []string {
				cmu.Lock()
				defer cmu.Unlock()
				return append([]string(nil), cancelled...)
			})
		}
	}
	// stdin closed without exit: a plugin that reads until EOF.
	logf("eof")
	if os.Getenv("HELPER_IGNORE_EXIT") != "" {
		time.Sleep(time.Hour)
	}
}

func helperRequest(m helperMsg, cancel <-chan struct{}, write func(any), cancelled func() []string) {
	var p struct {
		Config map[string]any `json:"config"`
	}
	_ = json.Unmarshal(m.Params, &p)
	cfg := p.Config
	if cfg == nil {
		cfg = map[string]any{}
	}
	str := func(k string) string { s, _ := cfg[k].(string); return s }
	num := func(k string) int { f, _ := cfg[k].(float64); return int(f) }
	ok := func(result any) {
		write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": result})
	}
	switch str("mode") {
	case "echo":
		ok(map[string]any{"rows": []any{cfg}})
	case "sleep":
		time.Sleep(time.Duration(num("ms")) * time.Millisecond)
		ok(map[string]any{"rows": []any{map[string]any{"ms": num("ms")}}})
	case "wait-cancel":
		select {
		case <-cancel:
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": map[string]any{"code": -32800, "message": "request cancelled"}})
		case <-time.After(10 * time.Second):
			ok(map[string]any{"rows": []any{}})
		}
	case "cancelled-ids":
		ids := cancelled()
		rows := make([]any, len(ids))
		for i, id := range ids {
			rows[i] = map[string]any{"id": id}
		}
		ok(map[string]any{"rows": rows})
	case "claims":
		for i := 0; i < num("n"); i++ {
			write(map[string]any{"jsonrpc": "2.0", "method": "session/claim", "params": map[string]any{
				"session": str("session"),
				"claim":   map[string]any{"outcome": "success", "summary": fmt.Sprintf("claim %d", i)},
			}})
		}
		ok(map[string]any{"rows": []any{}})
	case "error":
		e := map[string]any{"code": num("code"), "message": "plugin said no"}
		if d, has := cfg["data"]; has {
			e["data"] = d
		}
		write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "error": e})
	case "crash":
		fmt.Fprintln(os.Stderr, "boom: about to crash")
		os.Exit(3)
	case "bigline":
		write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"pad": strings.Repeat("x", num("bytes"))}})
	case "garbage":
		_, _ = os.Stdout.WriteString("this is not json-rpc\n")
	case "noresult":
		write(map[string]any{"jsonrpc": "2.0", "id": m.ID})
	case "env":
		env := map[string]any{}
		for _, kv := range os.Environ() {
			k, v, _ := strings.Cut(kv, "=")
			env[k] = v
		}
		ok(map[string]any{"rows": []any{env}})
	case "log":
		write(map[string]any{"jsonrpc": "2.0", "method": "log", "params": map[string]any{"level": "warn", "message": "helper says hello"}})
		fmt.Fprintln(os.Stderr, "helper stderr line")
		ok(map[string]any{"rows": []any{}})
	case "call-host":
		// A plugin-initiated request: the host must answer method-not-found.
		write(map[string]any{"jsonrpc": "2.0", "id": 99, "method": "host/anything"})
		ok(map[string]any{"rows": []any{}})
	default:
		ok(map[string]any{"rows": []any{}})
	}
}
