package main

import (
	"fmt"
	"net"
	"strings"
	"time"
)

// Defaults for a developer machine. The database name matches the example
// project's environment files.
const (
	defaultListen      = "127.0.0.1:18250"
	defaultDatabaseURL = "postgres://postgres@127.0.0.1:5432/crucible_booking?sslmode=disable"
	defaultShutdown    = 10 * time.Second
)

// config is the service configuration, read from CALENDAR_* variables.
type config struct {
	// Listen is the address to serve on (CALENDAR_LISTEN).
	Listen string
	// DatabaseURL is the PostgreSQL connection string (CALENDAR_DATABASE_URL).
	DatabaseURL string
	// RequireIfMatch makes PATCH without If-Match fail with 428
	// (CALENDAR_REQUIRE_IF_MATCH=1). Off by default so the same service can
	// show both the unsafe and the safe behaviour of a client.
	RequireIfMatch bool
	// EnableReset exposes POST /v1/test/reset (CALENDAR_ENABLE_RESET=1).
	EnableReset bool
	// ShutdownGrace bounds how long in-flight requests may finish after a
	// termination signal (CALENDAR_SHUTDOWN_GRACE).
	ShutdownGrace time.Duration
}

func loadConfig(getenv func(string) string) (config, error) {
	c := config{
		Listen:        orDefault(getenv("CALENDAR_LISTEN"), defaultListen),
		DatabaseURL:   orDefault(getenv("CALENDAR_DATABASE_URL"), defaultDatabaseURL),
		ShutdownGrace: defaultShutdown,
	}
	if _, _, err := net.SplitHostPort(c.Listen); err != nil {
		return c, fmt.Errorf("CALENDAR_LISTEN %q is not host:port: %w", c.Listen, err)
	}
	var err error
	if c.RequireIfMatch, err = flag("CALENDAR_REQUIRE_IF_MATCH", getenv); err != nil {
		return c, err
	}
	if c.EnableReset, err = flag("CALENDAR_ENABLE_RESET", getenv); err != nil {
		return c, err
	}
	if v := getenv("CALENDAR_SHUTDOWN_GRACE"); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return c, fmt.Errorf("CALENDAR_SHUTDOWN_GRACE %q is not a positive duration (for example 10s)", v)
		}
		c.ShutdownGrace = d
	}
	return c, nil
}

// flag parses a boolean variable that must be exactly "1" or "0" (or unset):
// a typo such as "yes" must not silently leave a safety switch off.
func flag(name string, getenv func(string) string) (bool, error) {
	switch v := strings.TrimSpace(getenv(name)); v {
	case "", "0":
		return false, nil
	case "1":
		return true, nil
	default:
		return false, fmt.Errorf("%s must be 1 or 0, got %q", name, v)
	}
}

func orDefault(v, def string) string {
	if v == "" {
		return def
	}
	return v
}
