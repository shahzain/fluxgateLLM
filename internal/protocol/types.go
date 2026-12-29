// Package protocol defines the canonical streaming wire model and the
// provider codecs (OpenAI, Anthropic, Gemini) that translate to and from it.
package protocol

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// StreamEventKind classifies a CanonicalEvent.
type StreamEventKind uint8

// Event kinds.
const (
	EventRoleStart StreamEventKind = iota + 1
	EventContentDelta
	EventToolCallDelta
	EventUsage
	EventDone
	EventError
)

func (k StreamEventKind) String() string {
	switch k {
	case EventRoleStart:
		return "role_start"
	case EventContentDelta:
		return "content_delta"
	case EventToolCallDelta:
		return "tool_call_delta"
	case EventUsage:
		return "usage"
	case EventDone:
		return "done"
	case EventError:
		return "error"
	}
	return fmt.Sprintf("kind(%d)", uint8(k))
}

// CanonicalEvent is the provider-neutral unit of a token stream.
//
// Conventions:
//   - EventContentDelta carries text in TextDelta and is coalescable.
//   - EventToolCallDelta carries, in TextDelta, the raw JSON array of an
//     OpenAI-style "tool_calls" delta; it is never coalesced.
//   - EventUsage carries FinishReason and/or token counts (cumulative).
type CanonicalEvent struct {
	Kind         StreamEventKind
	ID           string
	Model        string
	Provider     string
	Role         string
	TextDelta    string // Coalescable when adjacent events share Kind == EventContentDelta
	FinishReason string
	PromptTokens int
	OutputTokens int
	ErrCode      string
	ErrMessage   string
}

// Finish reasons (OpenAI vocabulary).
const (
	FinishStop      = "stop"
	FinishLength    = "length"
	FinishToolCalls = "tool_calls"
)

// ErrMalformedFrame is returned by Decode for frames whose payload is not
// valid for the codec. Callers may skip the frame and continue scanning.
var ErrMalformedFrame = errors.New("protocol: malformed frame")

// Message is a canonical chat message.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// UnmarshalJSON accepts content as a string or as an array of text parts.
func (m *Message) UnmarshalJSON(b []byte) error {
	var raw struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	m.Role = raw.Role
	m.Content = ""
	c := bytes.TrimSpace(raw.Content)
	switch {
	case len(c) == 0 || bytes.Equal(c, []byte("null")):
	case c[0] == '"':
		return json.Unmarshal(c, &m.Content)
	case c[0] == '[':
		var parts []struct {
			Type string `json:"type"`
			Text string `json:"text"`
		}
		if err := json.Unmarshal(c, &parts); err != nil {
			return err
		}
		for _, p := range parts {
			m.Content += p.Text
		}
	default:
		return fmt.Errorf("protocol: unsupported message content %.20q", c)
	}
	return nil
}

// Tool is a canonical function-tool declaration.
type Tool struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// UnmarshalJSON accepts both the flat form and the OpenAI
// {"type":"function","function":{...}} form.
func (t *Tool) UnmarshalJSON(b []byte) error {
	var raw struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
		Function    *struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		} `json:"function"`
	}
	if err := json.Unmarshal(b, &raw); err != nil {
		return err
	}
	if raw.Function != nil {
		*t = Tool{raw.Function.Name, raw.Function.Description, raw.Function.Parameters}
		return nil
	}
	*t = Tool{raw.Name, raw.Description, raw.Parameters}
	return nil
}

// ChatRequest is the canonical request, shaped like the OpenAI ingress body.
type ChatRequest struct {
	Model       string    `json:"model"`
	Messages    []Message `json:"messages"`
	Tools       []Tool    `json:"tools,omitempty"`
	MaxTokens   int       `json:"max_tokens,omitempty"`
	Temperature *float64  `json:"temperature,omitempty"`
	Stream      bool      `json:"stream"`
	System      string    `json:"-"` // optional extra system prompt (set by gateway)
}

// Usage reports token counts.
type Usage struct {
	PromptTokens int
	OutputTokens int
}

// Codec translates between the canonical model and one provider's wire format.
// A Codec holds per-stream decode state: use one instance per upstream stream.
// Codecs are not safe for concurrent use.
type Codec interface {
	Provider() string
	// Path is the upstream request path (including query) for model.
	Path(model string) string
	// EncodeRequest writes the provider-specific streaming request body.
	EncodeRequest(w io.Writer, req *ChatRequest) error
	// Decode converts a scanned frame into the first resulting event. ok is
	// false when the frame yields nothing (ping, empty delta). A frame may
	// yield more events; drain them with Pending. The frame is not retained.
	Decode(fr Frame, ev *CanonicalEvent) (ok bool, err error)
	// Pending pops the next queued event produced by the last Decode.
	Pending(ev *CanonicalEvent) bool
	// EncodeClient writes ev as OpenAI-compatible SSE frame(s) to w, giving
	// clients one wire contract regardless of upstream (failover-safe).
	EncodeClient(w io.Writer, ev *CanonicalEvent) error
}

// NewCodec returns a fresh Codec for provider ("openai","anthropic","gemini").
func NewCodec(provider string) (Codec, error) {
	switch provider {
	case "openai":
		return &openAICodec{}, nil
	case "anthropic":
		return &anthropicCodec{}, nil
	case "gemini":
		return &geminiCodec{}, nil
	}
	return nil, fmt.Errorf("protocol: unknown provider %q", provider)
}
