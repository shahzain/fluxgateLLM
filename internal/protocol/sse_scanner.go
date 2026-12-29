package protocol

import (
	"bytes"
	"errors"
	"io"
	"sync"
)

// Scanner limits.
const (
	DefaultMaxFrameBytes = 1 << 20 // 1 MiB cap per event
	initialBufBytes      = 16 << 10
	maxPooledBufBytes    = 64 << 10 // larger buffers are dropped, not pooled
	terminatorSlack      = 4        // room for the trailing blank-line bytes
)

// ErrFrameTooLarge is returned when a single SSE event exceeds the frame cap.
var ErrFrameTooLarge = errors.New("sse: frame exceeds max size")

var bufPool = sync.Pool{New: func() any {
	b := make([]byte, initialBufBytes)
	return &b
}}

// Frame is one dispatched SSE event. Event and Data alias scanner-owned
// memory and are valid only until the next call to Next or Close; copy
// anything that must outlive that.
type Frame struct {
	Event []byte
	Data  []byte
}

// Scanner incrementally parses a text/event-stream. It is not safe for
// concurrent use.
type Scanner struct {
	r       io.Reader
	bufp    *[]byte
	buf     []byte
	start   int // first unread byte
	end     int // end of valid bytes
	scan    int // resume position of the terminator search
	lineBeg int // start of the line being scanned
	max     int
	scratch []byte // joins multi-line data
	eof     bool
	err     error
	closed  bool
}

// NewScanner returns a Scanner over r. maxFrame <= 0 selects
// DefaultMaxFrameBytes. Call Close to recycle its buffer.
func NewScanner(r io.Reader, maxFrame int) *Scanner {
	if maxFrame <= 0 {
		maxFrame = DefaultMaxFrameBytes
	}
	bp := bufPool.Get().(*[]byte)
	return &Scanner{r: r, bufp: bp, buf: *bp, max: maxFrame}
}

// Next returns the next event with data. It returns io.EOF at a clean end of
// stream, ErrFrameTooLarge if an event exceeds the cap, or the reader's error.
// Comment lines and events without data are skipped.
func (s *Scanner) Next() (Frame, error) {
	if s.closed {
		return Frame{}, errors.New("sse: scanner closed")
	}
	for {
		if s.err != nil {
			return Frame{}, s.err
		}
		evEnd, next, found := s.find()
		if found {
			if evEnd-s.start > s.max+terminatorSlack {
				s.err = ErrFrameTooLarge
				continue
			}
			fr, ok := s.parse(s.buf[s.start:evEnd])
			s.start, s.scan, s.lineBeg = next, next, next
			if ok {
				return fr, nil
			}
			continue
		}
		if s.eof {
			s.err = io.EOF
			continue
		}
		if s.end-s.start > s.max+terminatorSlack {
			s.err = ErrFrameTooLarge
			continue
		}
		if err := s.fill(); err != nil {
			s.err = err
		}
	}
}

// find looks for a complete event in buf[start:end]. On success it returns
// the end of the event body and the offset after its blank-line terminator.
// At EOF a trailing unterminated event is returned as complete.
func (s *Scanner) find() (evEnd, next int, found bool) {
	buf, end := s.buf, s.end
	i := s.scan
	for ; i < end; i++ {
		c := buf[i]
		if c != '\n' && c != '\r' {
			continue
		}
		term := 1
		if c == '\r' {
			if i+1 >= end {
				if !s.eof {
					s.scan = i // might be the first half of \r\n
					return 0, 0, false
				}
			} else if buf[i+1] == '\n' {
				term = 2
			}
		}
		if i == s.lineBeg { // blank line
			if s.lineBeg == s.start { // stray blank line before any field
				s.start = i + term
				s.lineBeg = s.start
				i += term - 1
				continue
			}
			return i, i + term, true
		}
		s.lineBeg = i + term
		i += term - 1
	}
	s.scan = i
	if s.eof && s.start < end {
		return end, end, true
	}
	return 0, 0, false
}

// parse extracts event/data fields from one event body.
func (s *Scanner) parse(body []byte) (Frame, bool) {
	var (
		fr    Frame
		first []byte
		nData int
	)
	for len(body) > 0 {
		var line []byte
		if i := bytes.IndexAny(body, "\r\n"); i < 0 {
			line, body = body, nil
		} else {
			line = body[:i]
			skip := 1
			if body[i] == '\r' && i+1 < len(body) && body[i+1] == '\n' {
				skip = 2
			}
			body = body[i+skip:]
		}
		if len(line) == 0 || line[0] == ':' {
			continue
		}
		name, val := line, []byte(nil)
		if c := bytes.IndexByte(line, ':'); c >= 0 {
			name, val = line[:c], line[c+1:]
			if len(val) > 0 && val[0] == ' ' {
				val = val[1:]
			}
		}
		switch string(name) {
		case "data":
			switch nData {
			case 0:
				first = val
			case 1:
				s.scratch = append(append(s.scratch[:0], first...), '\n')
				s.scratch = append(s.scratch, val...)
			default:
				s.scratch = append(append(s.scratch, '\n'), val...)
			}
			nData++
		case "event":
			fr.Event = val
		}
	}
	switch {
	case nData == 0:
		return Frame{}, false
	case nData == 1:
		fr.Data = first
	default:
		fr.Data = s.scratch
	}
	return fr, len(fr.Data) > 0
}

// fill reads more bytes, compacting or growing the buffer as needed.
func (s *Scanner) fill() error {
	if s.end == len(s.buf) {
		if s.start > 0 {
			n := copy(s.buf, s.buf[s.start:s.end])
			clear(s.buf[n:s.end]) // do not leave stale copies behind
			s.scan -= s.start
			s.lineBeg -= s.start
			s.end, s.start = n, 0
		} else {
			limit := s.max + terminatorSlack
			if len(s.buf) >= limit {
				return ErrFrameTooLarge
			}
			nb := make([]byte, min(2*len(s.buf), limit))
			copy(nb, s.buf[:s.end])
			clear(s.buf[:s.end])
			s.buf = nb
			*s.bufp = nb
		}
	}
	for tries := 0; tries < 100; tries++ {
		n, err := s.r.Read(s.buf[s.end:])
		s.end += n
		if err != nil {
			if errors.Is(err, io.EOF) {
				s.eof = true
				return nil
			}
			return err
		}
		if n > 0 {
			return nil
		}
	}
	return io.ErrNoProgress
}

// Close zeroes the scanner's buffers and returns them to the pool. It is
// idempotent. Frames previously returned must not be used afterwards.
func (s *Scanner) Close() {
	if s.closed {
		return
	}
	s.closed = true
	clear(s.buf)
	clear(s.scratch[:cap(s.scratch)])
	s.scratch = nil
	if len(s.buf) == initialBufBytes {
		*s.bufp = s.buf
		bufPool.Put(s.bufp)
	}
	s.bufp, s.buf, s.r = nil, nil, nil
}
