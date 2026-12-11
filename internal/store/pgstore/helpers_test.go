package pgstore_test

import (
	"crypto/rand"
	"fmt"
)

func sprintf(format string, args ...any) string { return fmt.Sprintf(format, args...) }

// randReader is crypto/rand as an io.Reader value type.
type randReader struct{}

func (randReader) Read(p []byte) (int, error) { return rand.Read(p) }
