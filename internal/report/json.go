package report

import (
	"bytes"
	"encoding/json"
	"io"

	"github.com/crucible-verify/crucible/internal/errs"
)

// WriteJSON writes r as indented JSON followed by a newline. Field order is
// the struct order and every map is written with sorted keys, so equal
// reports serialize to equal bytes.
func WriteJSON(w io.Writer, r *Report) error {
	if r == nil {
		return errs.New(errs.KindInternal, "report.json", "nil report")
	}
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetIndent("", "  ")
	enc.SetEscapeHTML(false)
	if err := enc.Encode(r); err != nil {
		return errs.Wrap(errs.KindInternal, "report.json", err, "encode report")
	}
	if _, err := w.Write(buf.Bytes()); err != nil {
		return errs.Wrap(errs.KindStore, "report.json", err, "write report")
	}
	return nil
}

// ReadJSON decodes a report written by WriteJSON. Unknown fields and other
// schemas are rejected, so a report from an incompatible version is never
// compared silently.
func ReadJSON(rd io.Reader) (*Report, error) {
	const op = "report.read"
	dec := json.NewDecoder(rd)
	dec.DisallowUnknownFields()
	var r Report
	if err := dec.Decode(&r); err != nil {
		return nil, errs.Wrap(errs.KindUsage, op, err, "decode report")
	}
	if r.Schema != Schema {
		return nil, errs.Newf(errs.KindUsage, op, "unsupported report schema %q (want %s)", r.Schema, Schema).
			WithHint("compare reports produced by the same Crucible report version")
	}
	if dec.More() {
		return nil, errs.New(errs.KindUsage, op, "trailing data after the report")
	}
	return &r, nil
}
