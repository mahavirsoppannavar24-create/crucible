package proxy

// sseCutter counts server-sent events in a byte stream and reports where
// the limit-th event ends. An event ends at an empty line (a line
// terminator directly after another line terminator) following at least one
// non-empty line; terminators are CRLF, LF or CR, per the HTML
// server-sent events grammar. State carries across chunk boundaries.
type sseCutter struct {
	limit   int
	events  int
	lineLen int
	content bool // a non-empty line was seen since the last event end
	prevCR  bool
}

// take returns the part of p to deliver and whether the cut point was
// reached within it. When the cut falls on a CR that ends p, a following LF
// in the next chunk is not delivered: a lone CR is itself a complete line
// terminator, so the client still holds exactly limit whole events.
func (c *sseCutter) take(p []byte) ([]byte, bool) {
	if c.events >= c.limit {
		return nil, true
	}
	for i, b := range p {
		switch b {
		case '\n':
			if c.prevCR {
				c.prevCR = false
				continue
			}
			if c.endLine() {
				return p[:i+1], true
			}
		case '\r':
			c.prevCR = true
			if c.endLine() {
				if i+1 < len(p) && p[i+1] == '\n' {
					return p[:i+2], true
				}
				return p[:i+1], true
			}
		default:
			c.prevCR = false
			c.lineLen++
		}
	}
	return p, false
}

// endLine processes a line terminator; true when it completes the
// limit-th event.
func (c *sseCutter) endLine() bool {
	if c.lineLen > 0 {
		c.content = true
		c.lineLen = 0
		return false
	}
	if !c.content {
		return false
	}
	c.content = false
	c.events++
	return c.events >= c.limit
}
