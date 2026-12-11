package redact

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
)

// jsonDoc redacts one or more concatenated JSON documents (JSON or NDJSON)
// structurally. It streams tokens so that key order and number spelling are
// preserved; only whitespace is normalized, and only when something was
// redacted (an unchanged document is returned byte for byte). ok is false
// when the input is not entirely valid JSON.
func (r *Redactor) jsonDoc(b []byte) (out []byte, changed bool, ok bool) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.UseNumber()
	var buf bytes.Buffer
	buf.Grow(len(b))
	docs := 0
	for {
		tok, err := dec.Token()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return nil, false, false
		}
		if docs > 0 {
			buf.WriteByte('\n')
		}
		docs++
		if err := r.jsonValue(dec, tok, &buf, &changed); err != nil {
			return nil, false, false
		}
	}
	if docs == 0 {
		return nil, false, false
	}
	if !changed {
		return append([]byte(nil), b...), false, true
	}
	return buf.Bytes(), true, true
}

var errSyntax = errors.New("redact: invalid JSON")

// jsonValue writes the value that starts with tok.
func (r *Redactor) jsonValue(dec *json.Decoder, tok json.Token, buf *bytes.Buffer, changed *bool) error {
	switch t := tok.(type) {
	case json.Delim:
		switch t {
		case '{':
			buf.WriteByte('{')
			first := true
			for dec.More() {
				kt, err := dec.Token()
				if err != nil {
					return err
				}
				key, ok := kt.(string)
				if !ok {
					return errSyntax
				}
				if !first {
					buf.WriteByte(',')
				}
				first = false
				writeString(buf, key)
				buf.WriteByte(':')
				if r.jsonKeys[strings.ToLower(key)] {
					var raw json.RawMessage
					if err := dec.Decode(&raw); err != nil {
						return err
					}
					if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
						buf.WriteString("null")
						continue
					}
					writeString(buf, r.Tag(ruleName(strings.ToLower(key), "key"), rawScalar(raw)))
					*changed = true
					continue
				}
				vt, err := dec.Token()
				if err != nil {
					return err
				}
				if err := r.jsonValue(dec, vt, buf, changed); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim('}') {
				return errSyntax
			}
			buf.WriteByte('}')
			return nil
		case '[':
			buf.WriteByte('[')
			first := true
			for dec.More() {
				vt, err := dec.Token()
				if err != nil {
					return err
				}
				if !first {
					buf.WriteByte(',')
				}
				first = false
				if err := r.jsonValue(dec, vt, buf, changed); err != nil {
					return err
				}
			}
			end, err := dec.Token()
			if err != nil {
				return err
			}
			if end != json.Delim(']') {
				return errSyntax
			}
			buf.WriteByte(']')
			return nil
		}
		return errSyntax
	case string:
		s, ch := r.text(t, true)
		if ch {
			*changed = true
		}
		writeString(buf, s)
	case json.Number:
		buf.WriteString(t.String())
	case bool:
		if t {
			buf.WriteString("true")
		} else {
			buf.WriteString("false")
		}
	case nil:
		buf.WriteString("null")
	default:
		return errSyntax
	}
	return nil
}

// rawScalar is the value hashed into a key tag: the decoded string for
// strings, the compact JSON text otherwise.
func rawScalar(raw json.RawMessage) string {
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		return s
	}
	var c bytes.Buffer
	if err := json.Compact(&c, raw); err == nil {
		return c.String()
	}
	return string(raw)
}

func writeString(buf *bytes.Buffer, s string) {
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(s) // strings always encode
	// Encode appends a newline.
	buf.Truncate(buf.Len() - 1)
}
