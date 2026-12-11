package testkit

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"net"
	"net/url"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// EnvTestPG names the environment variable holding an administrative
// PostgreSQL connection string used to create per-test databases, for
// example postgres://postgres@127.0.0.1:5432/postgres. Tests that need
// PostgreSQL are skipped when it is unset.
const EnvTestPG = "CRUCIBLE_TEST_PG"

// TestDBPrefix prefixes every database created by tests.
const TestDBPrefix = "crucible_test_"

// PG is a fresh, empty database for one test.
type PG struct {
	Name string
	DSN  string
	Pool *pgxpool.Pool
}

// NewPG creates a database named crucible_test_<random>, returns a pool to
// it, and drops it when the test ends. It skips the test when
// CRUCIBLE_TEST_PG is not set.
func NewPG(t testing.TB) *PG {
	t.Helper()
	admin := os.Getenv(EnvTestPG)
	if admin == "" {
		t.Skipf("%s not set; skipping PostgreSQL test", EnvTestPG)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	var rnd [6]byte
	if _, err := rand.Read(rnd[:]); err != nil {
		t.Fatal(err)
	}
	name := TestDBPrefix + hex.EncodeToString(rnd[:])
	conn, err := pgx.Connect(ctx, admin)
	if err != nil {
		t.Fatalf("testkit: connect %s: %v", EnvTestPG, err)
	}
	defer conn.Close(ctx)
	if _, err := conn.Exec(ctx, "CREATE DATABASE "+pgx.Identifier{name}.Sanitize()); err != nil {
		t.Fatalf("testkit: create database: %v", err)
	}
	pcfg, err := pgxpool.ParseConfig(admin)
	if err != nil {
		t.Fatal(err)
	}
	pcfg.ConnConfig.Database = name
	pcfg.MaxConns = 8
	pool, err := pgxpool.NewWithConfig(ctx, pcfg)
	if err != nil {
		t.Fatalf("testkit: pool: %v", err)
	}
	t.Cleanup(func() {
		pool.Close()
		cctx, ccancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer ccancel()
		c, err := pgx.Connect(cctx, admin)
		if err != nil {
			t.Errorf("testkit: drop %s: %v", name, err)
			return
		}
		defer c.Close(cctx)
		if _, err := c.Exec(cctx, "DROP DATABASE IF EXISTS "+pgx.Identifier{name}.Sanitize()+" WITH (FORCE)"); err != nil {
			t.Errorf("testkit: drop %s: %v", name, err)
		}
	})
	return &PG{Name: name, DSN: databaseDSN(name, admin), Pool: pool}
}

// databaseDSN returns a URL connection string for the named database on the
// administrative server.
func databaseDSN(name, admin string) string {
	cfg, err := pgx.ParseConfig(admin)
	if err != nil {
		return admin
	}
	u := url.URL{Scheme: "postgres", Host: net.JoinHostPort(cfg.Host, strconv.Itoa(int(cfg.Port))), Path: "/" + name}
	if cfg.Password != "" {
		u.User = url.UserPassword(cfg.User, cfg.Password)
	} else {
		u.User = url.User(cfg.User)
	}
	if cfg.TLSConfig == nil {
		u.RawQuery = "sslmode=disable"
	}
	return u.String()
}
