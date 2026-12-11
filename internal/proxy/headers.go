package proxy

import (
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
)

// hopByHop are the RFC 9110 section 7.6.1 connection-specific headers,
// plus the legacy Proxy-Connection and Keep-Alive.
var hopByHop = []string{
	"Connection", "Proxy-Connection", "Keep-Alive", "Proxy-Authenticate",
	"Proxy-Authorization", "Te", "Trailer", "Transfer-Encoding", "Upgrade",
}

// removeHopByHop deletes hop-by-hop headers, including those named by the
// Connection header.
func removeHopByHop(h http.Header) {
	for _, v := range h.Values("Connection") {
		for _, name := range strings.Split(v, ",") {
			if name = strings.TrimSpace(name); name != "" {
				h.Del(name)
			}
		}
	}
	for _, name := range hopByHop {
		h.Del(name)
	}
}

func cloneHeader(h http.Header) http.Header {
	if h == nil {
		return http.Header{}
	}
	return h.Clone()
}

// rewriteLocation points an absolute Location header that refers to the
// upstream (same scheme, host and effective port, inside the base path) at
// the proxy address the client used, so redirects and created-resource
// links keep flowing through the proxy.
func rewriteLocation(h http.Header, base *url.URL, basePath, proxyHost string) {
	loc := h.Get("Location")
	if loc == "" || proxyHost == "" {
		return
	}
	u, err := url.Parse(loc)
	if err != nil || !u.IsAbs() {
		return
	}
	if !strings.EqualFold(u.Scheme, base.Scheme) || !sameHostPort(u, base) {
		return
	}
	if _, ok := relativePath(u.EscapedPath(), basePath); !ok {
		return
	}
	u.Scheme = "http"
	u.Host = proxyHost
	h.Set("Location", u.String())
}

func sameHostPort(a, b *url.URL) bool {
	if !strings.EqualFold(a.Hostname(), b.Hostname()) {
		return false
	}
	return effectivePort(a) == effectivePort(b)
}

func effectivePort(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	if strings.EqualFold(u.Scheme, "https") {
		return "443"
	}
	return "80"
}

// relativePath strips the upstream base path from an (escaped) request
// path. The base path must match whole segments: base /api accepts /api and
// /api/x but not /apix.
func relativePath(p, basePath string) (string, bool) {
	if p == "" {
		p = "/"
	}
	if basePath == "" {
		return p, true
	}
	if p == basePath {
		return "/", true
	}
	if strings.HasPrefix(p, basePath+"/") {
		return p[len(basePath):], true
	}
	return "", false
}

// parseTraceparent returns the trace id of a W3C traceparent header
// (version-traceid-parentid-flags), or "".
func parseTraceparent(v string) string {
	v = strings.TrimSpace(v)
	parts := strings.Split(v, "-")
	if len(parts) < 4 || len(parts[0]) != 2 || len(parts[1]) != 32 || len(parts[2]) != 16 {
		return ""
	}
	id := strings.ToLower(parts[1])
	if strings.Trim(id, "0123456789abcdef") != "" || id == strings.Repeat("0", 32) {
		return ""
	}
	return id
}

// urlHost renders host:port for a URL, substituting loopback for an
// unspecified bind address (0.0.0.0 or ::) because that address is not
// connectable as a destination everywhere.
func urlHost(addr net.Addr) string {
	tcp, ok := addr.(*net.TCPAddr)
	if !ok {
		return addr.String()
	}
	ip := tcp.IP
	if ip == nil || ip.IsUnspecified() {
		if ip != nil && ip.To4() == nil {
			ip = net.IPv6loopback
		} else {
			ip = net.IPv4(127, 0, 0, 1)
		}
	}
	return net.JoinHostPort(ip.String(), strconv.Itoa(tcp.Port))
}
