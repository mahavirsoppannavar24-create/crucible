package target

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"
)

// TestHelperProcess is not a test. The subprocess and plugin adapter tests
// start it by re-executing the test binary (the pattern of os/exec's own
// tests); HELPER_MODE selects the behaviour.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("CRUCIBLE_HELPER") != "1" {
		return
	}
	switch os.Getenv("HELPER_MODE") {
	case "plugin":
		helperPlugin()
	default:
		helperAgent()
	}
	os.Exit(0)
}

func helperInt(name string, def int) int {
	if v, err := strconv.Atoi(os.Getenv(name)); err == nil {
		return v
	}
	return def
}

func appendFile(path, s string) {
	f, err := os.OpenFile(path, os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0o600)
	if err != nil {
		fmt.Fprintln(os.Stderr, "helper:", err)
		os.Exit(90)
	}
	defer f.Close()
	_, _ = f.WriteString(s)
}

// spawnGrandchild starts another helper in the same process group and
// records its pid in HELPER_PIDFILE.
func spawnGrandchild(mode string, extraEnv ...string) {
	cmd := exec.Command(os.Args[0], "-test.run=^TestHelperProcess$", "--")
	cmd.Env = append([]string{"CRUCIBLE_HELPER=1", "HELPER_MODE=" + mode, "GORACE=atexit_sleep_ms=0"}, extraEnv...)
	if err := cmd.Start(); err != nil {
		fmt.Fprintln(os.Stderr, "helper: grandchild:", err)
		os.Exit(91)
	}
	appendFile(os.Getenv("HELPER_PIDFILE"), strconv.Itoa(cmd.Process.Pid)+"\n")
}

func helperAgent() {
	claims := os.Getenv("CRUCIBLE_CLAIMS_FILE")
	switch mode := os.Getenv("HELPER_MODE"); mode {
	case "exit":
		fmt.Fprint(os.Stderr, "agent says: something went wrong")
		os.Exit(helperInt("HELPER_CODE", 0))
	case "kill-self":
		_ = syscall.Kill(os.Getpid(), syscall.SIGKILL)
		time.Sleep(time.Minute)
	case "echo-stdin":
		b, _ := io.ReadAll(os.Stdin)
		_, _ = os.Stdout.Write(b)
	case "sleep":
		time.Sleep(time.Hour)
	case "sleep-with-grandchild":
		spawnGrandchild("sleep")
		time.Sleep(time.Hour)
	case "ignore-term-with-grandchild":
		signal.Ignore(syscall.SIGTERM)
		spawnGrandchild("ignore-term")
		time.Sleep(time.Hour)
	case "ignore-term":
		signal.Ignore(syscall.SIGTERM)
		time.Sleep(time.Hour)
	case "leave-grandchild":
		spawnGrandchild("sleep")
		fmt.Print("leader done")
	case "graceful-term":
		// Handles SIGTERM by writing a last claim and exiting 0.
		ch := make(chan os.Signal, 1)
		signal.Notify(ch, syscall.SIGTERM)
		appendFile(os.Getenv("HELPER_READYFILE"), "ready")
		<-ch
		appendFile(claims, `{"outcome":"partial","summary":"terminated while working","final":true}`+"\n")
	case "claims-partial":
		// Claim 1 whole, then wait for the test to confirm it arrived while
		// the process is still running, then claim 2 in two writes with a
		// pause in the middle of the line, then claim 3 without a newline.
		appendFile(claims, `{"outcome":"pending","summary":"first"}`+"\n")
		waitFor(os.Getenv("HELPER_GOFILE"))
		appendFile(claims, `{"outcome":"succ`)
		time.Sleep(250 * time.Millisecond)
		appendFile(claims, `ess","summary":"second","effects":[{"kind":"create","resource":"event","id":"evt_1","attributes":{"n":3}}]}`+"\n")
		appendFile(claims, `{"outcome":"success","summary":"third (no newline)","final":true}`)
	case "claims-invalid":
		appendFile(claims, `{"outcome":"done"}`+"\n")
		appendFile(claims, `{"outcome":"success","effects":[{"kind":"explode"}]}`+"\n")
		appendFile(claims, `{"outcome":"success","effct":[]}`+"\n")
		appendFile(claims, "not json\n")
		appendFile(claims, `{"outcome":"success","summary":"valid after invalid"}`+"\n")
	case "claims-truncate":
		appendFile(claims, `{"outcome":"success","summary":"before"}`+"\n")
		time.Sleep(200 * time.Millisecond)
		_ = os.WriteFile(claims, []byte("x\n"), 0o600)
		time.Sleep(200 * time.Millisecond)
	case "output-file":
		_ = os.WriteFile(os.Getenv("CRUCIBLE_OUTPUT_FILE"), []byte(`{"reply":"from file","n":2}`), 0o600)
		fmt.Print("from stdout")
	case "stdout-json":
		fmt.Print(`{"booked":true,"count":3}`)
	case "env":
		env := map[string]string{}
		for _, kv := range os.Environ() {
			k, v, _ := strings.Cut(kv, "=")
			env[k] = v
		}
		_ = json.NewEncoder(os.Stdout).Encode(env)
	case "flood":
		// More output than a pipe holds, on both streams, written
		// concurrently: a supervisor that stops draining deadlocks us.
		var wg sync.WaitGroup
		chunk := strings.Repeat("A", 4096)
		for _, w := range []*os.File{os.Stdout, os.Stderr} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; i < 700; i++ {
					_, _ = w.WriteString(chunk)
				}
			}()
		}
		wg.Wait()
	case "no-stdin-read":
		time.Sleep(300 * time.Millisecond)
	case "secret-echo":
		fmt.Print("the key is SECRET-VALUE-123")
		appendFile(claims, `{"outcome":"success","summary":"used SECRET-VALUE-123","data":{"token":"SECRET-VALUE-123"}}`+"\n")
	default:
		fmt.Fprintln(os.Stderr, "unknown helper mode", mode)
		os.Exit(92)
	}
}

func waitFor(path string) {
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		if _, err := os.Stat(path); err == nil {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	fmt.Fprintln(os.Stderr, "helper: timed out waiting for", path)
	os.Exit(93)
}

// helperPlugin is a minimal plugin for the end-to-end test of the plugin
// adapter against the real plugin host.
func helperPlugin() {
	var wmu sync.Mutex
	write := func(v any) {
		b, _ := json.Marshal(v)
		wmu.Lock()
		defer wmu.Unlock()
		_, _ = os.Stdout.Write(append(b, '\n'))
	}
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 1<<20), 16<<20)
	var wg sync.WaitGroup
	for sc.Scan() {
		var m struct {
			ID     *json.RawMessage `json:"id"`
			Method string           `json:"method"`
			Params json.RawMessage  `json:"params"`
		}
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		switch m.Method {
		case "initialize":
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"protocol": "1", "capabilities": []string{"target"}}})
		case "shutdown":
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{}})
		case "exit":
			wg.Wait()
			os.Exit(0)
		case "target/prepare":
			write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{}})
		case "target/runSession":
			wg.Add(1)
			go func() {
				defer wg.Done()
				var p struct {
					Session struct {
						ID    string         `json:"id"`
						Key   string         `json:"key"`
						Input map[string]any `json:"input"`
					} `json:"session"`
				}
				_ = json.Unmarshal(m.Params, &p)
				mode, _ := p.Session.Input["mode"].(string)
				if mode == "sleep" {
					time.Sleep(time.Hour)
				}
				delay, _ := p.Session.Input["delayMs"].(float64)
				time.Sleep(time.Duration(delay) * time.Millisecond)
				// Claims are addressed by id, as the protocol requires.
				for i := 0; i < 3; i++ {
					write(map[string]any{"jsonrpc": "2.0", "method": "session/claim", "params": map[string]any{
						"session": p.Session.ID,
						"claim":   map[string]any{"outcome": "success", "summary": fmt.Sprintf("%s claim %d", p.Session.Key, i)},
					}})
				}
				write(map[string]any{"jsonrpc": "2.0", "id": m.ID, "result": map[string]any{"status": "completed", "output": map[string]any{"who": p.Session.Key}, "exitCode": 0}})
			}()
		}
	}
}
