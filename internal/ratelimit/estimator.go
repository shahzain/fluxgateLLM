// Package ratelimit implements the dual RPM + TPM token-bucket limiter with
// pre-flight reservation and post-stream refund/overdraft reconciliation.
package ratelimit

import "github.com/fluxgate-llm/fluxgate-llm/internal/protocol"

// Output-reservation defaults (SPEC 3.3).
const (
	DefaultOutputReserve = 512
	MaxOutputReserveCap  = 4096
	// MessageFramingTokens is the per-message framing overhead estimate.
	MessageFramingTokens = 4
)

// ReserveOutput returns the output-token reservation for a request's
// max_tokens using the package defaults.
func ReserveOutput(maxTokens int) int {
	return ReserveOutputWith(maxTokens, DefaultOutputReserve, MaxOutputReserveCap)
}

// ReserveOutputWith returns the output reservation: def when maxTokens <= 0,
// maxTokens itself when 0 < maxTokens <= limit, and limit when it exceeds it.
func ReserveOutputWith(maxTokens, def, limit int) int {
	switch {
	case maxTokens <= 0:
		return def
	case maxTokens > limit:
		return limit
	}
	return maxTokens
}

// scanBytes counts ASCII bytes and non-ASCII runes (UTF-8 lead bytes) in s
// without decoding or allocating.
func scanBytes[T ~string | ~[]byte](s T) (ascii, nonASCII int) {
	for i := 0; i < len(s); i++ {
		b := s[i]
		switch {
		case b < 0x80:
			ascii++
		case b&0xC0 != 0x80: // lead byte; continuation bytes are skipped
			nonASCII++
		}
	}
	return
}

// EstimatePromptTokens estimates input tokens for req:
// (asciiBytes+3)/4 + 2*nonASCIIRunes + 4*len(messages), over message
// contents, the optional system prompt, and tool definitions. It performs no
// heap allocation.
func EstimatePromptTokens(req *protocol.ChatRequest) int {
	var ascii, non int
	add := func(a, n int) { ascii += a; non += n }
	for i := range req.Messages {
		add(scanBytes(req.Messages[i].Content))
	}
	add(scanBytes(req.System))
	for i := range req.Tools {
		t := &req.Tools[i]
		add(scanBytes(t.Name))
		add(scanBytes(t.Description))
		add(scanBytes(t.Parameters))
	}
	return (ascii+3)/4 + non*2 + MessageFramingTokens*len(req.Messages)
}
