package protocol

import (
	"io"
	"strconv"
	"time"
	"unicode/utf8"
)

const defaultClientID = "chatcmpl-fluxgate"

// pendingQ queues extra events produced by a single Decode call.
type pendingQ struct {
	q          [4]CanonicalEvent
	head, size int
}

func (p *pendingQ) push(ev CanonicalEvent) {
	if p.size == len(p.q) {
		return // cannot happen: codecs push at most 3 events per frame
	}
	p.q[(p.head+p.size)%len(p.q)] = ev
	p.size++
}

func (p *pendingQ) pop(ev *CanonicalEvent) bool {
	if p.size == 0 {
		return false
	}
	*ev = p.q[p.head]
	p.q[p.head] = CanonicalEvent{}
	p.head = (p.head + 1) % len(p.q)
	p.size--
	return true
}

func (p *pendingQ) reset() {
	for p.size > 0 {
		p.q[p.head] = CanonicalEvent{}
		p.head = (p.head + 1) % len(p.q)
		p.size--
	}
}

// AppendClientFrame appends ev to dst as OpenAI-compatible SSE frame(s) and
// returns the extended slice. It is the single client wire contract shared by
// every upstream codec. Events with nothing to say append nothing.
func AppendClientFrame(dst []byte, ev *CanonicalEvent) []byte {
	switch ev.Kind {
	case EventRoleStart:
		role := ev.Role
		if role == "" {
			role = "assistant"
		}
		dst = chunkOpen(dst, ev)
		dst = append(dst, `"choices":[{"index":0,"delta":{"role":`...)
		dst = appendJSONString(dst, role)
		dst = append(dst, `,"content":""},"finish_reason":null}]}`...)
		return append(dst, "\n\n"...)
	case EventContentDelta:
		dst = chunkOpen(dst, ev)
		dst = append(dst, `"choices":[{"index":0,"delta":{"content":`...)
		dst = appendJSONString(dst, ev.TextDelta)
		dst = append(dst, `},"finish_reason":null}]}`...)
		return append(dst, "\n\n"...)
	case EventToolCallDelta:
		dst = chunkOpen(dst, ev)
		dst = append(dst, `"choices":[{"index":0,"delta":{"tool_calls":`...)
		dst = append(dst, ev.TextDelta...)
		dst = append(dst, `},"finish_reason":null}]}`...)
		return append(dst, "\n\n"...)
	case EventUsage:
		if ev.FinishReason != "" {
			dst = chunkOpen(dst, ev)
			dst = append(dst, `"choices":[{"index":0,"delta":{},"finish_reason":`...)
			dst = appendJSONString(dst, ev.FinishReason)
			dst = append(dst, `}]}`...)
			dst = append(dst, "\n\n"...)
		}
		if ev.PromptTokens > 0 || ev.OutputTokens > 0 {
			dst = chunkOpen(dst, ev)
			dst = append(dst, `"choices":[],"usage":{"prompt_tokens":`...)
			dst = strconv.AppendInt(dst, int64(ev.PromptTokens), 10)
			dst = append(dst, `,"completion_tokens":`...)
			dst = strconv.AppendInt(dst, int64(ev.OutputTokens), 10)
			dst = append(dst, `,"total_tokens":`...)
			dst = strconv.AppendInt(dst, int64(ev.PromptTokens+ev.OutputTokens), 10)
			dst = append(dst, `}}`...)
			dst = append(dst, "\n\n"...)
		}
		return dst
	case EventDone:
		return append(dst, "data: [DONE]\n\n"...)
	case EventError:
		dst = append(dst, `data: {"error":{"code":`...)
		dst = appendJSONString(dst, ev.ErrCode)
		dst = append(dst, `,"message":`...)
		dst = appendJSONString(dst, ev.ErrMessage)
		dst = append(dst, `}}`...)
		return append(dst, "\n\n"...)
	}
	return dst
}

func chunkOpen(dst []byte, ev *CanonicalEvent) []byte {
	id := ev.ID
	if id == "" {
		id = defaultClientID
	}
	dst = append(dst, `data: {"id":`...)
	dst = appendJSONString(dst, id)
	dst = append(dst, `,"object":"chat.completion.chunk","created":`...)
	dst = strconv.AppendInt(dst, time.Now().Unix(), 10)
	dst = append(dst, `,"model":`...)
	dst = appendJSONString(dst, ev.Model)
	return append(dst, ',')
}

const hexDigits = "0123456789abcdef"

// appendJSONString appends s as a quoted JSON string, replacing invalid
// UTF-8 with U+FFFD. It never allocates beyond growing dst.
func appendJSONString(dst []byte, s string) []byte {
	dst = append(dst, '"')
	for i := 0; i < len(s); {
		c := s[i]
		if c < utf8.RuneSelf {
			switch {
			case c == '"' || c == '\\':
				dst = append(dst, '\\', c)
			case c == '\n':
				dst = append(dst, '\\', 'n')
			case c == '\r':
				dst = append(dst, '\\', 'r')
			case c == '\t':
				dst = append(dst, '\\', 't')
			case c < 0x20:
				dst = append(dst, '\\', 'u', '0', '0', hexDigits[c>>4], hexDigits[c&0xf])
			default:
				dst = append(dst, c)
			}
			i++
			continue
		}
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			dst = append(dst, `�`...)
		} else {
			dst = append(dst, s[i:i+size]...)
		}
		i += size
	}
	return append(dst, '"')
}

// clientWriter is the shared EncodeClient implementation (reused scratch).
type clientWriter struct{ buf []byte }

func (c *clientWriter) write(w io.Writer, ev *CanonicalEvent) error {
	c.buf = AppendClientFrame(c.buf[:0], ev)
	if len(c.buf) == 0 {
		return nil
	}
	_, err := w.Write(c.buf)
	return err
}
