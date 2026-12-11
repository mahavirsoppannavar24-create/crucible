// Command crucible verifies what AI agents and automated workflows actually
// do to systems of record, under controlled faults, reproducibly. See
// `crucible --help`.
package main

import (
	"context"
	"fmt"
	"os"
	"os/signal"
	"syscall"

	"github.com/crucible-verify/crucible/internal/cli"
	"github.com/crucible-verify/crucible/internal/errs"
)

func main() {
	ctx, cancel := context.WithCancel(context.Background())
	sigs := make(chan os.Signal, 2)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		// The first signal cancels the context: commands stop starting
		// work, tear down what they started (trial teardown, proxies, agent
		// process groups, leases) and return. A second signal abandons the
		// cleanup.
		s := <-sigs
		fmt.Fprintf(os.Stderr, "received %s, cleaning up (send again to exit immediately)\n", s)
		cancel()
		<-sigs
		os.Exit(errs.ExitInterrupted)
	}()
	code := cli.Main(ctx, os.Args[1:], cli.IO{})
	cancel()
	os.Exit(code)
}
