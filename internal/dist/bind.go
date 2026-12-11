package dist

import (
	"net"
	"net/netip"
	"strings"

	"github.com/crucible-verify/crucible/internal/errs"
)

// Tokens are the coordinator's bearer tokens.
type Tokens struct {
	// Client authenticates run endpoints (CRUCIBLE_COORDINATOR_TOKEN).
	Client string
	// Worker authenticates worker endpoints (CRUCIBLE_WORKER_TOKEN).
	Worker string
}

// CheckBind refuses to expose an unauthenticated coordinator: unless both
// tokens are set, addr must be a loopback address. Only literal loopback IPs
// and "localhost" count as loopback; an empty host (all interfaces) or any
// other name does not, because what a name resolves to can change after the
// check.
func CheckBind(addr string, tokens Tokens) error {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return &errs.Error{Kind: errs.KindConfig, Op: "coordinator.bind", Msg: "invalid listen address " + addr,
			Hint: "use host:port, e.g. 127.0.0.1:18200", Err: err}
	}
	if tokens.Client != "" && tokens.Worker != "" {
		return nil
	}
	if isLoopback(host) {
		return nil
	}
	var missing []string
	if tokens.Client == "" {
		missing = append(missing, "CRUCIBLE_COORDINATOR_TOKEN")
	}
	if tokens.Worker == "" {
		missing = append(missing, "CRUCIBLE_WORKER_TOKEN")
	}
	return errs.Newf(errs.KindConfig, "coordinator.bind",
		"refusing to listen on non-loopback address %s without authentication (%s not set)", addr, strings.Join(missing, ", ")).
		WithHint("set both tokens (or *_FILE variants), or bind 127.0.0.1")
}

func isLoopback(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip, err := netip.ParseAddr(strings.TrimSuffix(strings.TrimPrefix(host, "["), "]"))
	if err != nil {
		return false
	}
	return ip.Unmap().IsLoopback()
}
