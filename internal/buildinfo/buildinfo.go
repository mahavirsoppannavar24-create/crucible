// Package buildinfo reports the version of the running binary.
//
// Release builds set Version with
//
//	-ldflags "-X github.com/crucible-verify/crucible/internal/buildinfo.Version=v0.1.0"
//
// Development builds fall back to the module version and VCS revision that
// the Go toolchain embeds.
package buildinfo

import (
	"runtime"
	"runtime/debug"
	"sync"
)

// Version is set at link time for release builds.
var Version = ""

// Info describes the binary.
type Info struct {
	Version   string `json:"version"`
	Revision  string `json:"revision,omitempty"`
	Modified  bool   `json:"modified,omitempty"`
	GoVersion string `json:"goVersion"`
	Platform  string `json:"platform"`
}

var (
	once   sync.Once
	cached Info
)

// Get returns the build information.
func Get() Info {
	once.Do(func() {
		cached = Info{Version: Version, GoVersion: runtime.Version(), Platform: runtime.GOOS + "/" + runtime.GOARCH}
		bi, ok := debug.ReadBuildInfo()
		if !ok {
			if cached.Version == "" {
				cached.Version = "devel"
			}
			return
		}
		if cached.Version == "" {
			cached.Version = bi.Main.Version
		}
		for _, s := range bi.Settings {
			switch s.Key {
			case "vcs.revision":
				cached.Revision = s.Value
			case "vcs.modified":
				cached.Modified = s.Value == "true"
			}
		}
		if cached.Version == "" || cached.Version == "(devel)" {
			cached.Version = "devel"
		}
	})
	return cached
}

// String renders "crucible <version> (<revision>[-dirty]) <go> <platform>".
func (i Info) String() string {
	s := "crucible " + i.Version
	if i.Revision != "" {
		rev := i.Revision
		if len(rev) > 12 {
			rev = rev[:12]
		}
		if i.Modified {
			rev += "-dirty"
		}
		s += " (" + rev + ")"
	}
	return s + " " + i.GoVersion + " " + i.Platform
}
